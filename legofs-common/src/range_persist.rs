//! Fallible persistence for an exact byte range of a mapped storage region.
//!
//! The filesystem owns ordering and publication. Providers only make one
//! validated range durable according to their configured primitive and return
//! a receipt that can be checked independently.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fmt;
use std::fs::OpenOptions;
use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

pub const RANGE_PERSIST_RECEIPT_SCHEMA: &str = "legofs.range-persist.v1";
/// Receipt schema emitted by external helpers built before the BadFS→LegoFS rename.
pub const LEGACY_RANGE_PERSIST_RECEIPT_SCHEMA: &str = "badfs.range-persist.v1";
pub const RANGE_PERSIST_TRACE_SCHEMA: &str = "legofs.range-persist-trace.v1";
pub const DEFAULT_EXTERNAL_TIMEOUT_MS: u64 = 5_000;
pub const MIN_EXTERNAL_TIMEOUT_MS: u64 = 100;
// Keep the production default short, while allowing a bounded budget for
// serialized device simulators where a valid mailbox command may wait behind
// large concurrent mappings. The provider still kills and reaps the helper at
// this configured deadline.
pub const MAX_EXTERNAL_TIMEOUT_MS: u64 = 600_000;
pub const MAX_HELPER_OUTPUT_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RangePersistPurpose {
    PoolHeader,
    ExtentDescriptor,
    AllocationMetadata,
    Payload,
    Sanitize,
    ReleaseMetadata,
}

impl RangePersistPurpose {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PoolHeader => "pool-header",
            Self::ExtentDescriptor => "extent-descriptor",
            Self::AllocationMetadata => "allocation-metadata",
            Self::Payload => "payload",
            Self::Sanitize => "sanitize",
            Self::ReleaseMetadata => "release-metadata",
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct RangePersistDeviceIdentity {
    pub major: u32,
    pub minor: u32,
}

#[derive(Debug, Clone)]
pub struct RangePersistRequest {
    pub request_id: u64,
    pub device_path: PathBuf,
    pub device_identity: RangePersistDeviceIdentity,
    pub offset: u64,
    pub length: u64,
    pub region_length: u64,
    pub purpose: RangePersistPurpose,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RangePersistReceipt {
    pub request_id: u64,
    pub device_identity: RangePersistDeviceIdentity,
    pub requested_offset: u64,
    pub requested_length: u64,
    pub effective_offset: u64,
    pub effective_length: u64,
    pub purpose: RangePersistPurpose,
    pub mechanism: String,
    pub raw_errno: i32,
    pub provider_evidence: Value,
}

#[derive(Debug, Clone, Copy)]
pub struct MappedPersistRegion {
    pub base: *mut u8,
    pub length: u64,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RangePersistError {
    pub class: &'static str,
    pub raw_errno: Option<i32>,
    pub message: String,
}

impl RangePersistError {
    fn new(class: &'static str, message: impl Into<String>) -> Self {
        Self {
            class,
            raw_errno: None,
            message: message.into(),
        }
    }

    fn errno(class: &'static str, raw_errno: i32, message: impl Into<String>) -> Self {
        Self {
            class,
            raw_errno: Some(raw_errno),
            message: message.into(),
        }
    }
}

impl fmt::Display for RangePersistError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.raw_errno {
            Some(errno) => write!(
                formatter,
                "{} (errno {}): {}",
                self.class, errno, self.message
            ),
            None => write!(formatter, "{}: {}", self.class, self.message),
        }
    }
}

impl std::error::Error for RangePersistError {}

pub trait RangePersistProvider: Send + Sync {
    fn kind(&self) -> &'static str;

    /// Alignment used to form persistence requests. This is deliberately
    /// independent of the device-DAX mmap base/length alignment. Providers
    /// that can accept exact byte ranges may retain the default of one.
    fn request_alignment(&self) -> u64 {
        1
    }

    fn persist(
        &self,
        request: &RangePersistRequest,
        mapping: MappedPersistRegion,
    ) -> Result<RangePersistReceipt, RangePersistError>;
}

/// Filesystem-owned admission around a physical persistence operation.
///
/// The provider still defines how an exact range becomes durable.  This hook
/// only lets the serving layer establish a quiescent software boundary before
/// the provider enters that operation.  In particular, a CXL SQ/CQ server can
/// stop publishing new completions and wait for older response cachelines to
/// be consumed before a device-wide persistence handoff starts.
pub trait RangePersistAdmission: Send + Sync {
    fn enter(&self) -> std::io::Result<Box<dyn RangePersistAdmissionGuard>>;
}

/// Dropping the guard re-opens the serving publication boundary.
pub trait RangePersistAdmissionGuard: Send {}

impl<T: Send> RangePersistAdmissionGuard for T {}

pub struct RangePersistTrace {
    path: PathBuf,
    strict: bool,
    sequence: AtomicU64,
    start: Instant,
    writer: Mutex<()>,
}

impl RangePersistTrace {
    pub fn new(path: impl Into<PathBuf>, strict: bool) -> Result<Self, RangePersistError> {
        let path = path.into();
        if !path.is_absolute() {
            return Err(RangePersistError::new(
                "invalid-trace-path",
                "persistence trace path must be absolute",
            ));
        }
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|error| {
                RangePersistError::errno(
                    "trace-open",
                    error.raw_os_error().unwrap_or(libc::EIO),
                    error.to_string(),
                )
            })?;
        Ok(Self {
            path,
            strict,
            sequence: AtomicU64::new(1),
            start: Instant::now(),
            writer: Mutex::new(()),
        })
    }

    fn append(
        &self,
        event: &str,
        provider_kind: &str,
        request: &RangePersistRequest,
        fields: Value,
    ) -> Result<(), RangePersistError> {
        let _guard = self
            .writer
            .lock()
            .map_err(|_| RangePersistError::new("trace-lock", "trace lock was poisoned"))?;
        let mut record = json!({
            "schema_version": RANGE_PERSIST_TRACE_SCHEMA,
            "seq": self.sequence.fetch_add(1, Ordering::Relaxed),
            "monotonic_ns": self.start.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            "event": event,
            "request_id": request.request_id,
            "device_major": request.device_identity.major,
            "device_minor": request.device_identity.minor,
            "requested_offset": request.offset,
            "requested_length": request.length,
            "purpose": request.purpose.as_str(),
            "provider_kind": provider_kind,
        });
        if let (Some(record), Some(fields)) = (record.as_object_mut(), fields.as_object()) {
            record.extend(fields.clone());
        }
        let mut encoded = serde_json::to_vec(&record)
            .map_err(|error| RangePersistError::new("trace-encode", error.to_string()))?;
        encoded.push(b'\n');
        let result = OpenOptions::new()
            .append(true)
            .open(&self.path)
            .and_then(|mut file| file.write_all(&encoded));
        match result {
            Ok(()) => Ok(()),
            Err(error) if !self.strict => {
                log::error!("range persistence trace write failed: {}", error);
                Ok(())
            }
            Err(error) => Err(RangePersistError::errno(
                "trace-write",
                error.raw_os_error().unwrap_or(libc::EIO),
                error.to_string(),
            )),
        }
    }
}

fn validate_request(
    request: &RangePersistRequest,
    mapping: MappedPersistRegion,
) -> Result<(), RangePersistError> {
    let end = request
        .offset
        .checked_add(request.length)
        .ok_or_else(|| RangePersistError::new("invalid-range", "requested range overflows"))?;
    if request.request_id == 0
        || request.length == 0
        || request.region_length == 0
        || end > request.region_length
        || mapping.base.is_null()
        || mapping.length != request.region_length
    {
        return Err(RangePersistError::new(
            "invalid-range",
            "request is empty, out of bounds, or does not match the mapped region",
        ));
    }
    Ok(())
}

fn trace_begin(
    trace: Option<&RangePersistTrace>,
    provider_kind: &str,
    request: &RangePersistRequest,
) -> Result<(), RangePersistError> {
    match trace {
        Some(trace) => trace.append("persist_begin", provider_kind, request, json!({})),
        None => Ok(()),
    }
}

fn trace_success(
    trace: Option<&RangePersistTrace>,
    provider_kind: &str,
    request: &RangePersistRequest,
    receipt: &RangePersistReceipt,
    receipt_bytes: &[u8],
    helper_exit_code: Option<i32>,
) -> Result<(), RangePersistError> {
    match trace {
        Some(trace) => trace.append(
            "persist_success",
            provider_kind,
            request,
            json!({
                "effective_offset": receipt.effective_offset,
                "effective_length": receipt.effective_length,
                "mechanism": receipt.mechanism,
                "raw_errno": receipt.raw_errno,
                "helper_exit_code": helper_exit_code,
                "receipt_sha256": sha256_hex(receipt_bytes),
            }),
        ),
        None => Ok(()),
    }
}

fn trace_failure(
    trace: Option<&RangePersistTrace>,
    provider_kind: &str,
    request: &RangePersistRequest,
    stage: &str,
    error: &RangePersistError,
    helper_exit_code: Option<i32>,
    helper_signal: Option<i32>,
    timed_out: bool,
    stderr: &[u8],
) -> Result<(), RangePersistError> {
    match trace {
        Some(trace) => trace.append(
            "persist_failure",
            provider_kind,
            request,
            json!({
                "stage": stage,
                "error_class": error.class,
                "raw_errno": error.raw_errno,
                "helper_exit_code": helper_exit_code,
                "helper_signal": helper_signal,
                "timed_out": timed_out,
                "stderr_sha256": sha256_hex(stderr),
            }),
        ),
        None => Ok(()),
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut encoded = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(encoded, "{byte:02x}");
    }
    encoded
}

pub struct MsyncRangePersistProvider {
    trace: Option<Arc<RangePersistTrace>>,
    minimum_alignment: u64,
}

impl MsyncRangePersistProvider {
    pub fn new(trace: Option<Arc<RangePersistTrace>>, minimum_alignment: u64) -> Self {
        Self {
            trace,
            minimum_alignment,
        }
    }

    pub fn for_system_pages(
        trace: Option<Arc<RangePersistTrace>>,
    ) -> Result<Self, RangePersistError> {
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page <= 0 {
            return Err(RangePersistError::new(
                "page-size",
                "unable to determine system page size",
            ));
        }
        Ok(Self::new(trace, page as u64))
    }
}

fn effective_msync_range(
    request: &RangePersistRequest,
    alignment: u64,
) -> Result<(u64, u64), RangePersistError> {
    if alignment == 0
        || !alignment.is_power_of_two()
        || !request.region_length.is_multiple_of(alignment)
    {
        return Err(RangePersistError::new(
            "msync-alignment",
            "mapping length and persistence alignment are incompatible",
        ));
    }
    let requested_end = request
        .offset
        .checked_add(request.length)
        .ok_or_else(|| RangePersistError::new("range-overflow", "persistence range overflows"))?;
    let effective_offset = request.offset / alignment * alignment;
    let effective_end = requested_end
        .checked_add(alignment - 1)
        .map(|end| end / alignment * alignment)
        .unwrap_or(request.region_length)
        .min(request.region_length);
    Ok((effective_offset, effective_end - effective_offset))
}

impl RangePersistProvider for MsyncRangePersistProvider {
    fn kind(&self) -> &'static str {
        "msync"
    }

    fn request_alignment(&self) -> u64 {
        self.minimum_alignment
    }

    fn persist(
        &self,
        request: &RangePersistRequest,
        mapping: MappedPersistRegion,
    ) -> Result<RangePersistReceipt, RangePersistError> {
        validate_request(request, mapping)?;
        trace_begin(self.trace.as_deref(), self.kind(), request)?;
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page <= 0 {
            let error = RangePersistError::new("page-size", "unable to determine page size");
            trace_failure(
                self.trace.as_deref(),
                self.kind(),
                request,
                "validate",
                &error,
                None,
                None,
                false,
                &[],
            )?;
            return Err(error);
        }
        let page = page as u64;
        if self.minimum_alignment < page || !self.minimum_alignment.is_multiple_of(page) {
            let error = RangePersistError::new(
                "msync-alignment",
                "persistence alignment must be a positive system-page multiple",
            );
            trace_failure(
                self.trace.as_deref(),
                self.kind(),
                request,
                "validate",
                &error,
                None,
                None,
                false,
                &[],
            )?;
            return Err(error);
        }
        let (effective_offset, effective_length) =
            effective_msync_range(request, self.minimum_alignment)?;
        let rc = unsafe {
            libc::msync(
                mapping.base.add(effective_offset as usize) as *mut libc::c_void,
                effective_length as usize,
                libc::MS_SYNC,
            )
        };
        if rc != 0 {
            let io = std::io::Error::last_os_error();
            let error = RangePersistError::errno(
                "msync",
                io.raw_os_error().unwrap_or(libc::EIO),
                io.to_string(),
            );
            trace_failure(
                self.trace.as_deref(),
                self.kind(),
                request,
                "msync",
                &error,
                None,
                None,
                false,
                &[],
            )?;
            return Err(error);
        }
        let receipt = RangePersistReceipt {
            request_id: request.request_id,
            device_identity: request.device_identity,
            requested_offset: request.offset,
            requested_length: request.length,
            effective_offset,
            effective_length,
            purpose: request.purpose,
            mechanism: "msync-ms-sync".to_owned(),
            raw_errno: 0,
            provider_evidence: json!({}),
        };
        let bytes = serde_json::to_vec(&receipt)
            .map_err(|error| RangePersistError::new("receipt-encode", error.to_string()))?;
        trace_success(
            self.trace.as_deref(),
            self.kind(),
            request,
            &receipt,
            &bytes,
            None,
        )?;
        Ok(receipt)
    }
}

pub struct ExternalCommandRangePersistProvider {
    helper: PathBuf,
    timeout: Duration,
    trace: Option<Arc<RangePersistTrace>>,
}

impl ExternalCommandRangePersistProvider {
    pub fn new(
        helper: impl Into<PathBuf>,
        timeout: Duration,
        trace: Option<Arc<RangePersistTrace>>,
    ) -> Result<Self, RangePersistError> {
        let helper = helper.into();
        if !helper.is_absolute() {
            return Err(RangePersistError::new(
                "invalid-helper",
                "persistence helper path must be absolute",
            ));
        }
        let timeout_ms = timeout.as_millis();
        if !(MIN_EXTERNAL_TIMEOUT_MS as u128..=MAX_EXTERNAL_TIMEOUT_MS as u128)
            .contains(&timeout_ms)
        {
            return Err(RangePersistError::new(
                "invalid-timeout",
                "helper timeout is outside the supported range",
            ));
        }
        let metadata = std::fs::metadata(&helper).map_err(|error| {
            RangePersistError::errno(
                "helper-stat",
                error.raw_os_error().unwrap_or(libc::EIO),
                error.to_string(),
            )
        })?;
        if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
            return Err(RangePersistError::new(
                "invalid-helper",
                "persistence helper must be a regular executable",
            ));
        }
        Ok(Self {
            helper,
            timeout,
            trace,
        })
    }

    fn invoke(&self, request: &RangePersistRequest) -> Result<HelperOutput, RangePersistError> {
        let mut child = Command::new(&self.helper)
            .arg("--device")
            .arg(&request.device_path)
            .arg("--device-major")
            .arg(request.device_identity.major.to_string())
            .arg("--device-minor")
            .arg(request.device_identity.minor.to_string())
            .arg("--offset")
            .arg(request.offset.to_string())
            .arg("--length")
            .arg(request.length.to_string())
            .arg("--region-length")
            .arg(request.region_length.to_string())
            .arg("--purpose")
            .arg(request.purpose.as_str())
            .arg("--request-id")
            .arg(request.request_id.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| {
                RangePersistError::errno(
                    "helper-spawn",
                    error.raw_os_error().unwrap_or(libc::EIO),
                    error.to_string(),
                )
            })?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| RangePersistError::new("helper-stdout", "stdout pipe missing"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| RangePersistError::new("helper-stderr", "stderr pipe missing"))?;
        let stdout_reader = thread::spawn(move || read_capped(stdout));
        let stderr_reader = thread::spawn(move || read_capped(stderr));
        let (status, timed_out) = wait_for_child(&mut child, self.timeout)?;
        let stdout = stdout_reader
            .join()
            .map_err(|_| RangePersistError::new("helper-stdout", "stdout reader panicked"))??;
        let stderr = stderr_reader
            .join()
            .map_err(|_| RangePersistError::new("helper-stderr", "stderr reader panicked"))??;
        Ok(HelperOutput {
            status,
            timed_out,
            stdout: stdout.bytes,
            stdout_oversize: stdout.oversize,
            stderr: stderr.bytes,
        })
    }
}

impl RangePersistProvider for ExternalCommandRangePersistProvider {
    fn kind(&self) -> &'static str {
        "external"
    }

    fn persist(
        &self,
        request: &RangePersistRequest,
        mapping: MappedPersistRegion,
    ) -> Result<RangePersistReceipt, RangePersistError> {
        validate_request(request, mapping)?;
        trace_begin(self.trace.as_deref(), self.kind(), request)?;
        let output = match self.invoke(request) {
            Ok(output) => output,
            Err(error) => {
                trace_failure(
                    self.trace.as_deref(),
                    self.kind(),
                    request,
                    "spawn-or-wait",
                    &error,
                    None,
                    None,
                    false,
                    &[],
                )?;
                return Err(error);
            }
        };
        use std::os::unix::process::ExitStatusExt;
        let exit_code = output.status.code();
        let signal = output.status.signal();
        let failure = if output.timed_out {
            Some(RangePersistError::new(
                "helper-timeout",
                "persistence helper timed out",
            ))
        } else if !output.status.success() {
            Some(RangePersistError::new(
                "helper-exit",
                "persistence helper exited unsuccessfully",
            ))
        } else if output.stdout_oversize {
            Some(RangePersistError::new(
                "helper-output-oversize",
                "persistence helper stdout exceeds 64 KiB",
            ))
        } else {
            None
        };
        if let Some(error) = failure {
            trace_failure(
                self.trace.as_deref(),
                self.kind(),
                request,
                "helper",
                &error,
                exit_code,
                signal,
                output.timed_out,
                &output.stderr,
            )?;
            return Err(error);
        }
        let raw: ExternalReceipt = match serde_json::from_slice(&output.stdout) {
            Ok(raw) => raw,
            Err(parse_error) => {
                let error = RangePersistError::new("malformed-receipt", parse_error.to_string());
                trace_failure(
                    self.trace.as_deref(),
                    self.kind(),
                    request,
                    "receipt-parse",
                    &error,
                    exit_code,
                    signal,
                    false,
                    &output.stderr,
                )?;
                return Err(error);
            }
        };
        let receipt = match validate_external_receipt(request, raw) {
            Ok(receipt) => receipt,
            Err(error) => {
                trace_failure(
                    self.trace.as_deref(),
                    self.kind(),
                    request,
                    "receipt-validate",
                    &error,
                    exit_code,
                    signal,
                    false,
                    &output.stderr,
                )?;
                return Err(error);
            }
        };
        trace_success(
            self.trace.as_deref(),
            self.kind(),
            request,
            &receipt,
            &output.stdout,
            exit_code,
        )?;
        Ok(receipt)
    }
}

#[derive(Deserialize)]
struct ExternalReceipt {
    schema_version: String,
    status: String,
    request_id: u64,
    device_major: u32,
    device_minor: u32,
    requested_offset: u64,
    requested_length: u64,
    effective_offset: u64,
    effective_length: u64,
    purpose: String,
    mechanism: String,
    raw_errno: i32,
    #[serde(default)]
    provider_evidence: Value,
}

fn validate_external_receipt(
    request: &RangePersistRequest,
    raw: ExternalReceipt,
) -> Result<RangePersistReceipt, RangePersistError> {
    let effective_end = raw
        .effective_offset
        .checked_add(raw.effective_length)
        .ok_or_else(|| RangePersistError::new("receipt-range", "effective range overflows"))?;
    let requested_end = request.offset + request.length;
    let printable_mechanism = !raw.mechanism.is_empty()
        && raw.mechanism.len() <= 128
        && raw
            .mechanism
            .bytes()
            .all(|byte| (0x21..=0x7e).contains(&byte));
    if (raw.schema_version != RANGE_PERSIST_RECEIPT_SCHEMA
        && raw.schema_version != LEGACY_RANGE_PERSIST_RECEIPT_SCHEMA)
        || raw.status != "ok"
        || raw.request_id != request.request_id
        || raw.device_major != request.device_identity.major
        || raw.device_minor != request.device_identity.minor
        || raw.requested_offset != request.offset
        || raw.requested_length != request.length
        || raw.purpose != request.purpose.as_str()
        || raw.raw_errno != 0
        || raw.effective_length == 0
        || raw.effective_offset > request.offset
        || effective_end < requested_end
        || effective_end > request.region_length
        || !printable_mechanism
        || !raw.provider_evidence.is_object()
    {
        return Err(RangePersistError::new(
            "receipt-mismatch",
            "helper receipt does not match the requested identity and coverage",
        ));
    }
    Ok(RangePersistReceipt {
        request_id: raw.request_id,
        device_identity: RangePersistDeviceIdentity {
            major: raw.device_major,
            minor: raw.device_minor,
        },
        requested_offset: raw.requested_offset,
        requested_length: raw.requested_length,
        effective_offset: raw.effective_offset,
        effective_length: raw.effective_length,
        purpose: request.purpose,
        mechanism: raw.mechanism,
        raw_errno: raw.raw_errno,
        provider_evidence: raw.provider_evidence,
    })
}

struct CappedOutput {
    bytes: Vec<u8>,
    oversize: bool,
}

fn read_capped(mut reader: impl Read) -> Result<CappedOutput, RangePersistError> {
    let mut captured = Vec::new();
    let mut buffer = [0u8; 8 * 1024];
    let mut oversize = false;
    loop {
        let count = reader
            .read(&mut buffer)
            .map_err(|error| RangePersistError::new("helper-read", error.to_string()))?;
        if count == 0 {
            break;
        }
        let remaining = (MAX_HELPER_OUTPUT_BYTES + 1).saturating_sub(captured.len());
        if remaining > 0 {
            captured.extend_from_slice(&buffer[..count.min(remaining)]);
        }
        if captured.len() > MAX_HELPER_OUTPUT_BYTES || count > remaining {
            oversize = true;
        }
    }
    Ok(CappedOutput {
        bytes: captured,
        oversize,
    })
}

struct HelperOutput {
    status: ExitStatus,
    timed_out: bool,
    stdout: Vec<u8>,
    stdout_oversize: bool,
    stderr: Vec<u8>,
}

fn wait_for_child(
    child: &mut Child,
    timeout: Duration,
) -> Result<(ExitStatus, bool), RangePersistError> {
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Ok((status, false)),
            Ok(None) if Instant::now() < deadline => thread::sleep(Duration::from_millis(5)),
            Ok(None) => {
                child
                    .kill()
                    .map_err(|error| RangePersistError::new("helper-kill", error.to_string()))?;
                let status = child
                    .wait()
                    .map_err(|error| RangePersistError::new("helper-reap", error.to_string()))?;
                return Ok((status, true));
            }
            Err(error) => {
                return Err(RangePersistError::new("helper-wait", error.to_string()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn scratch(name: &str) -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "legofs-range-persist-{}-{}-{nonce}",
            std::process::id(),
            name
        ));
        std::fs::create_dir(&path).unwrap();
        path
    }

    fn request(device: &Path) -> RangePersistRequest {
        RangePersistRequest {
            request_id: 17,
            device_path: device.to_owned(),
            device_identity: RangePersistDeviceIdentity { major: 0, minor: 0 },
            offset: 4096,
            length: 4096,
            region_length: 16384,
            purpose: RangePersistPurpose::Payload,
        }
    }

    fn helper(root: &Path, body: &str) -> PathBuf {
        let path = root.join("helper");
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        let mut permissions = std::fs::metadata(&path).unwrap().permissions();
        permissions.set_mode(0o750);
        std::fs::set_permissions(&path, permissions).unwrap();
        path
    }

    fn success_json() -> String {
        json!({
            "schema_version": RANGE_PERSIST_RECEIPT_SCHEMA,
            "status": "ok",
            "request_id": 17,
            "device_major": 0,
            "device_minor": 0,
            "requested_offset": 4096,
            "requested_length": 4096,
            "effective_offset": 4096,
            "effective_length": 4096,
            "purpose": "payload",
            "mechanism": "fake-range-persist",
            "raw_errno": 0,
            "provider_evidence": {}
        })
        .to_string()
    }

    #[test]
    fn external_provider_accepts_one_exact_receipt() {
        let legacy = success_json().replace(
            RANGE_PERSIST_RECEIPT_SCHEMA,
            LEGACY_RANGE_PERSIST_RECEIPT_SCHEMA,
        );
        for (name, receipt) in [("success", success_json()), ("success-legacy", legacy)] {
            let root = scratch(name);
            let device = root.join("device");
            std::fs::write(&device, vec![0u8; 16384]).unwrap();
            let helper = helper(&root, &format!("printf '%s\\n' '{receipt}'"));
            let provider =
                ExternalCommandRangePersistProvider::new(helper, Duration::from_millis(500), None)
                    .unwrap();
            let receipt = provider
                .persist(
                    &request(&device),
                    MappedPersistRegion {
                        base: 1usize as *mut u8,
                        length: 16384,
                    },
                )
                .unwrap();
            assert_eq!(receipt.requested_offset, 4096);
            assert_eq!(receipt.effective_length, 4096);
            let _ = std::fs::remove_dir_all(root);
        }
    }

    #[test]
    fn external_provider_accepts_bounded_simulator_timeout() {
        let root = scratch("simulator-timeout-bound");
        let helper = helper(&root, "exit 0");
        ExternalCommandRangePersistProvider::new(
            &helper,
            Duration::from_millis(MAX_EXTERNAL_TIMEOUT_MS),
            None,
        )
        .unwrap();
        assert_eq!(
            ExternalCommandRangePersistProvider::new(
                helper,
                Duration::from_millis(MAX_EXTERNAL_TIMEOUT_MS + 1),
                None,
            )
            .err()
            .unwrap()
            .class,
            "invalid-timeout"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn external_provider_rejects_malformed_trailing_and_mismatched_receipts() {
        for (name, body) in [
            ("malformed", "printf '{not-json}'".to_owned()),
            (
                "trailing",
                format!("printf '%s' '{} trailing'", success_json()),
            ),
            (
                "wrong-range",
                format!(
                    "printf '%s' '{}'",
                    success_json().replace("\"requested_offset\":4096", "\"requested_offset\":0")
                ),
            ),
            (
                "unknown-schema",
                format!(
                    "printf '%s' '{}'",
                    success_json().replace(RANGE_PERSIST_RECEIPT_SCHEMA, "other.range-persist.v1")
                ),
            ),
        ] {
            let root = scratch(name);
            let device = root.join("device");
            std::fs::write(&device, vec![0u8; 16384]).unwrap();
            let helper = helper(&root, &body);
            let provider =
                ExternalCommandRangePersistProvider::new(helper, Duration::from_millis(500), None)
                    .unwrap();
            assert!(provider
                .persist(
                    &request(&device),
                    MappedPersistRegion {
                        base: 1usize as *mut u8,
                        length: 16384,
                    },
                )
                .is_err());
            let _ = std::fs::remove_dir_all(root);
        }
    }

    #[test]
    fn external_provider_rejects_wrong_identity_and_insufficient_coverage() {
        for (name, receipt) in [
            (
                "wrong-device",
                success_json().replace("\"device_minor\":0", "\"device_minor\":9"),
            ),
            (
                "short-coverage",
                success_json().replace("\"effective_length\":4096", "\"effective_length\":1"),
            ),
            (
                "provider-error",
                success_json()
                    .replace("\"status\":\"ok\"", "\"status\":\"error\"")
                    .replace("\"raw_errno\":0", "\"raw_errno\":5"),
            ),
        ] {
            let root = scratch(name);
            let device = root.join("device");
            std::fs::write(&device, vec![0u8; 16384]).unwrap();
            let helper = helper(&root, &format!("printf '%s' '{receipt}'"));
            let provider =
                ExternalCommandRangePersistProvider::new(helper, Duration::from_millis(500), None)
                    .unwrap();
            assert_eq!(
                provider
                    .persist(
                        &request(&device),
                        MappedPersistRegion {
                            base: 1usize as *mut u8,
                            length: 16384,
                        },
                    )
                    .unwrap_err()
                    .class,
                "receipt-mismatch"
            );
            let _ = std::fs::remove_dir_all(root);
        }
    }

    #[test]
    fn external_provider_rejects_false_success_nonzero_exit_and_signal() {
        for (name, body) in [
            (
                "nonzero-with-success",
                format!("printf '%s' '{}'; exit 7", success_json()),
            ),
            ("signal", "kill -TERM $$".to_owned()),
        ] {
            let root = scratch(name);
            let device = root.join("device");
            std::fs::write(&device, vec![0u8; 16384]).unwrap();
            let helper = helper(&root, &body);
            let provider =
                ExternalCommandRangePersistProvider::new(helper, Duration::from_millis(500), None)
                    .unwrap();
            assert_eq!(
                provider
                    .persist(
                        &request(&device),
                        MappedPersistRegion {
                            base: 1usize as *mut u8,
                            length: 16384,
                        },
                    )
                    .unwrap_err()
                    .class,
                "helper-exit"
            );
            let _ = std::fs::remove_dir_all(root);
        }
    }

    #[test]
    fn external_provider_rejects_oversize_stdout() {
        let root = scratch("oversize");
        let device = root.join("device");
        std::fs::write(&device, vec![0u8; 16384]).unwrap();
        let helper = helper(&root, "head -c 65537 /dev/zero | tr '\\000' x");
        let provider =
            ExternalCommandRangePersistProvider::new(helper, Duration::from_millis(500), None)
                .unwrap();
        assert_eq!(
            provider
                .persist(
                    &request(&device),
                    MappedPersistRegion {
                        base: 1usize as *mut u8,
                        length: 16384,
                    },
                )
                .unwrap_err()
                .class,
            "helper-output-oversize"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn external_provider_times_out_and_reaps_the_helper() {
        let root = scratch("timeout");
        let device = root.join("device");
        std::fs::write(&device, vec![0u8; 16384]).unwrap();
        let helper = helper(&root, "exec sleep 5");
        let provider =
            ExternalCommandRangePersistProvider::new(helper, Duration::from_millis(100), None)
                .unwrap();
        let error = provider
            .persist(
                &request(&device),
                MappedPersistRegion {
                    base: 1usize as *mut u8,
                    length: 16384,
                },
            )
            .unwrap_err();
        assert_eq!(error.class, "helper-timeout", "{error:?}");
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn msync_provider_persists_a_regular_file_mapping() {
        let root = scratch("msync");
        let device = root.join("device");
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&device)
            .unwrap();
        file.set_len(16384).unwrap();
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                16384,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                std::os::unix::io::AsRawFd::as_raw_fd(&file),
                0,
            )
        };
        assert_ne!(ptr, libc::MAP_FAILED);
        let provider = MsyncRangePersistProvider::new(None, 4096);
        let receipt = provider
            .persist(
                &request(&device),
                MappedPersistRegion {
                    base: ptr as *mut u8,
                    length: 16384,
                },
            )
            .unwrap();
        assert_eq!(receipt.mechanism, "msync-ms-sync");
        unsafe {
            libc::munmap(ptr, 16384);
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn msync_provider_expands_effective_range_to_device_alignment() {
        let mut request = request(Path::new("/dev/dax-test"));
        request.region_length = 4 * 1024 * 1024;
        let (offset, length) = effective_msync_range(&request, 2 * 1024 * 1024).unwrap();
        assert_eq!(offset, 0);
        assert_eq!(length, 2 * 1024 * 1024);

        request.offset = 2 * 1024 * 1024 - 4096;
        request.length = 8192;
        let (offset, length) = effective_msync_range(&request, 2 * 1024 * 1024).unwrap();
        assert_eq!(offset, 0);
        assert_eq!(length, 4 * 1024 * 1024);
    }

    #[test]
    fn strict_trace_failure_fails_the_persist_request_closed() {
        let root = scratch("strict-trace");
        let device = root.join("device");
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&device)
            .unwrap();
        file.set_len(16384).unwrap();
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                16384,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                std::os::unix::io::AsRawFd::as_raw_fd(&file),
                0,
            )
        };
        assert_ne!(ptr, libc::MAP_FAILED);
        let trace_path = root.join("trace.jsonl");
        let trace = Arc::new(RangePersistTrace::new(&trace_path, true).unwrap());
        std::fs::remove_file(&trace_path).unwrap();
        std::fs::create_dir(&trace_path).unwrap();
        let provider = MsyncRangePersistProvider::new(Some(trace), 4096);
        assert_eq!(
            provider
                .persist(
                    &request(&device),
                    MappedPersistRegion {
                        base: ptr as *mut u8,
                        length: 16384,
                    },
                )
                .unwrap_err()
                .class,
            "trace-write"
        );
        unsafe {
            libc::munmap(ptr, 16384);
        }
        let _ = std::fs::remove_dir_all(root);
    }
}
