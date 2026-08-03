use badfs_common::error::Error as BadfsError;
use badfs_common::fabric::{
    fabric_checksum, FabricCapabilities, FabricEndpoint, FabricKind, FabricPathStats,
    FabricRegionId, FABRIC_PROTOCOL_VERSION,
};
use badfs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use badfs_common::lifecycle::{
    LifecycleAudit, LifecycleFailpoint, LifecycleFailpointSpec, LifecycleFileInfo, LifecycleLease,
    LifecycleOperationResult, LifecycleOperationStatus, LifecycleReadGrant,
    LifecycleReadLeaseStatus, LifecycleReadResult, LifecycleReserveRequest,
    LifecycleWritePrecondition, LogicalRange,
};
use badfs_common::rpc::{BadfsService, BadfsServiceClient};
use badfs_server::{
    reject_retired_trusted_direct_final_from_env, BackendKind, BadfsServer, CxlPersistMode,
    ServerConfig,
};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt::Write as _;
use std::fs::{File, OpenOptions};
use std::future::{poll_fn, Future};
use std::io::{self, Write as IoWrite};
use std::net::SocketAddr;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, SystemTime};
use tarpc::context;
use tarpc::server::{self, Channel};
use tokio_serde::formats::Bincode;

type AppResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

const OWNER_A: u64 = 10_001;
const OWNER_B: u64 = 20_002;
const VISIBILITY_FILE_ID: u64 = 103;
const POOL_SIZE: u64 = 32 * 1024 * 1024;
const MAX_EXTENTS: usize = 24;
const RPC_TIMEOUT: Duration = Duration::from_secs(60 * 60);

fn rpc_context() -> context::Context {
    let mut context = context::current();
    context.deadline = SystemTime::now() + RPC_TIMEOUT;
    context
}

#[derive(Clone)]
enum Atom {
    Nil,
    Keyword(String),
    Text(String),
    Bool(bool),
}

impl Atom {
    fn text(value: impl Into<String>) -> Self {
        Self::Text(value.into())
    }

    fn keyword(value: impl Into<String>) -> Self {
        Self::Keyword(value.into())
    }

    fn render(&self) -> AppResult<String> {
        match self {
            Self::Nil => Ok("nil".to_owned()),
            Self::Keyword(value) => {
                require_keyword(value)?;
                Ok(format!(":{value}"))
            }
            Self::Text(value) => Ok(serde_json::to_string(value)?),
            Self::Bool(value) => Ok(value.to_string()),
        }
    }
}

#[derive(Clone)]
struct Mop {
    function: char,
    key: String,
    value: Atom,
}

impl Mop {
    fn read(key: impl Into<String>, value: Atom) -> Self {
        Self {
            function: 'r',
            key: key.into(),
            value,
        }
    }

    fn write(key: impl Into<String>, value: Atom) -> Self {
        Self {
            function: 'w',
            key: key.into(),
            value,
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Completion {
    Invoke,
    Ok,
    Fail,
}

impl Completion {
    fn as_str(self) -> &'static str {
        match self {
            Self::Invoke => "invoke",
            Self::Ok => "ok",
            Self::Fail => "fail",
        }
    }
}

#[derive(Clone)]
struct HistoryOp {
    completion: Completion,
    process: u64,
    mops: Vec<Mop>,
}

#[derive(Clone, Default)]
struct History {
    operations: Vec<HistoryOp>,
}

impl History {
    fn push(&mut self, completion: Completion, process: u64, mops: Vec<Mop>) {
        self.operations.push(HistoryOp {
            completion,
            process,
            mops,
        });
    }

    fn invoke(&mut self, process: u64, mops: Vec<Mop>) {
        self.push(Completion::Invoke, process, mops);
    }

    fn ok(&mut self, process: u64, mops: Vec<Mop>) {
        self.push(Completion::Ok, process, mops);
    }

    fn fail(&mut self, process: u64, mops: Vec<Mop>) {
        self.push(Completion::Fail, process, mops);
    }

    fn replace_last_ok_read(&mut self, key: &str, value: Atom) -> AppResult<()> {
        for operation in self.operations.iter_mut().rev() {
            if operation.completion != Completion::Ok {
                continue;
            }
            for mop in operation.mops.iter_mut().rev() {
                if mop.function == 'r' && mop.key == key {
                    mop.value = value;
                    return Ok(());
                }
            }
        }
        fail(format!("missing final read mutation target {key}"))
    }

    fn mark_last_write_failed(&mut self, key: &str) -> AppResult<()> {
        for operation in self.operations.iter_mut().rev() {
            if operation.completion == Completion::Ok
                && operation
                    .mops
                    .iter()
                    .any(|mop| mop.function == 'w' && mop.key == key)
            {
                operation.completion = Completion::Fail;
                return Ok(());
            }
        }
        fail(format!("missing write completion mutation target {key}"))
    }

    fn write_edn(&self, path: &Path) -> AppResult<()> {
        let mut output = String::from("[");
        for (index, operation) in self.operations.iter().enumerate() {
            if index != 0 {
                output.push('\n');
                output.push(' ');
            }
            write!(
                output,
                "{{:type :{}, :process {}, :f :txn, :value [",
                operation.completion.as_str(),
                operation.process
            )?;
            for (mop_index, mop) in operation.mops.iter().enumerate() {
                if mop_index != 0 {
                    output.push(' ');
                }
                require_keyword(&mop.key)?;
                write!(
                    output,
                    "[:{} :{} {}]",
                    mop.function,
                    mop.key,
                    mop.value.render()?
                )?;
            }
            output.push_str("]}");
        }
        output.push_str("]\n");
        std::fs::write(path, output)?;
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct Candidate {
    lease: LifecycleLease,
    checksum: u64,
}

struct DirectReadTrace {
    file: Mutex<File>,
    next_sequence: AtomicU64,
}

struct ConcurrencyTrace {
    file: Mutex<File>,
    next_sequence: AtomicU64,
}

impl ConcurrencyTrace {
    fn create(path: &Path) -> AppResult<Self> {
        let file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(path)?;
        Ok(Self {
            file: Mutex::new(file),
            next_sequence: AtomicU64::new(1),
        })
    }

    fn record(&self, mut event: Value) -> AppResult<u64> {
        let sequence = self.next_sequence.fetch_add(1, AtomicOrdering::Relaxed);
        let object = event
            .as_object_mut()
            .ok_or_else(|| other_error("concurrency trace event is not an object"))?;
        object.insert("seq".to_owned(), json!(sequence));
        let mut encoded = serde_json::to_vec(&event)?;
        encoded.push(b'\n');
        let mut file = self
            .file
            .lock()
            .map_err(|_| other_error("concurrency trace lock poisoned"))?;
        file.write_all(&encoded)?;
        file.flush()?;
        Ok(sequence)
    }
}

impl DirectReadTrace {
    fn create(path: &Path) -> AppResult<Self> {
        let file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(path)?;
        Ok(Self {
            file: Mutex::new(file),
            next_sequence: AtomicU64::new(1),
        })
    }

    fn record(&self, mut event: Value) -> AppResult<()> {
        let sequence = self.next_sequence.fetch_add(1, AtomicOrdering::Relaxed);
        let object = event
            .as_object_mut()
            .ok_or_else(|| other_error("direct-read trace event is not an object"))?;
        object.insert("seq".to_owned(), json!(sequence));
        let mut encoded = serde_json::to_vec(&event)?;
        encoded.push(b'\n');
        let mut file = self
            .file
            .lock()
            .map_err(|_| other_error("trace lock poisoned"))?;
        file.write_all(&encoded)?;
        file.flush()?;
        Ok(())
    }
}

struct HistoryClient {
    process: u64,
    owner: u64,
    rpc: BadfsServiceClient,
    region_id: FabricRegionId,
    pool_path: PathBuf,
    region_size: u64,
    map_alignment: u64,
    direct_read: bool,
    direct_read_trace: Option<Arc<DirectReadTrace>>,
}

impl HistoryClient {
    async fn connect(
        address: SocketAddr,
        process: u64,
        owner: u64,
        region_id: FabricRegionId,
        pool_path: PathBuf,
        region_size: u64,
        map_alignment: u64,
        direct_read: bool,
        direct_read_trace: Option<Arc<DirectReadTrace>>,
    ) -> AppResult<Self> {
        let stream = tokio::net::TcpStream::connect(address).await?;
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let rpc = BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
        let mut capabilities = FabricCapabilities::RPC_BLOB
            | FabricCapabilities::LIFECYCLE_BLOB
            | FabricCapabilities::SHARED_REGION
            | FabricCapabilities::LIFECYCLE_DIRECT_FINAL;
        if direct_read {
            capabilities = capabilities | FabricCapabilities::LIFECYCLE_DIRECT_READ;
        }
        let endpoint = FabricEndpoint {
            protocol_version: FABRIC_PROTOCOL_VERSION,
            owner,
            kind: FabricKind::Cxl,
            supported_region_ids: vec![region_id],
            capabilities,
        };
        let session = rpc.connect_fabric(rpc_context(), endpoint).await?;
        require(
            session.client_owner == owner
                && session.selected_region == Some(region_id)
                && session
                    .capabilities
                    .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL)
                && (!direct_read
                    || session
                        .capabilities
                        .contains(FabricCapabilities::LIFECYCLE_DIRECT_READ)),
            "lifecycle direct capability was not negotiated",
        )?;
        Ok(Self {
            process,
            owner,
            rpc,
            region_id,
            pool_path,
            region_size,
            map_alignment,
            direct_read,
            direct_read_trace,
        })
    }

    async fn ensure_file(&self, file_id: u64, name: &str) -> AppResult<()> {
        self.rpc
            .lifecycle_ensure_file(rpc_context(), file_id, name.to_owned())
            .await??;
        Ok(())
    }

    async fn file_info(&self, file_id: u64) -> AppResult<LifecycleFileInfo> {
        Ok(self
            .rpc
            .lifecycle_file_info(rpc_context(), file_id)
            .await??)
    }

    async fn audit(&self) -> AppResult<LifecycleAudit> {
        Ok(self.rpc.lifecycle_audit(rpc_context()).await??)
    }

    async fn reserve(
        &self,
        op_id: u64,
        file_id: u64,
        range: LogicalRange,
        expected_layout_epoch: u64,
    ) -> AppResult<LifecycleOperationResult> {
        Ok(self
            .rpc
            .lifecycle_reserve(
                rpc_context(),
                LifecycleReserveRequest {
                    op_id,
                    owner: self.owner,
                    file_id,
                    range,
                    precondition: LifecycleWritePrecondition::LayoutEpoch(expected_layout_epoch),
                    failpoint: None,
                },
            )
            .await??)
    }

    async fn begin_direct(
        &self,
        op_id: u64,
        file_id: u64,
        range: LogicalRange,
        expected_layout_epoch: u64,
        data: &[u8],
    ) -> AppResult<Candidate> {
        require(
            data.len() == range.length as usize,
            "direct history writes must fill the range",
        )?;
        let reserved = self
            .reserve(op_id, file_id, range, expected_layout_epoch)
            .await?;
        require_status(&reserved, LifecycleOperationStatus::Pending, "reserve")?;
        let lease = reserved
            .lease()
            .ok_or_else(|| other_error("reserve did not return a lease"))?;
        self.prepare_reserved_direct(lease, data).await
    }

    async fn prepare_reserved_direct(
        &self,
        lease: LifecycleLease,
        data: &[u8],
    ) -> AppResult<Candidate> {
        require(
            lease.owner == self.owner && data.len() == lease.range.length as usize,
            "reserved direct lease identity mismatch",
        )?;
        let prepared = self
            .rpc
            .lifecycle_prepare(rpc_context(), lease, None)
            .await??;
        require_status(&prepared, LifecycleOperationStatus::Pending, "prepare")?;
        let grant = self
            .rpc
            .lifecycle_direct_grant(rpc_context(), lease)
            .await??;
        require(
            grant.lease == lease
                && grant.region_id == self.region_id
                && grant.data_length == lease.range.length,
            "direct grant identity mismatch",
        )?;
        let mapping = FabricRegionMapping::open(
            &self.pool_path,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadWrite,
        )?;
        mapping.write(grant.mapping_offset, data)?;
        let full = mapping.read(grant.mapping_offset, grant.data_length as usize)?;
        let checksum = fabric_checksum(&full);
        drop(mapping);
        let stored = self
            .rpc
            .lifecycle_store_direct(rpc_context(), lease, 0, lease.range.length, checksum, None)
            .await??;
        require_status(&stored, LifecycleOperationStatus::Pending, "direct store")?;
        Ok(Candidate { lease, checksum })
    }

    async fn persist_commit(&self, candidate: Candidate) -> AppResult<()> {
        let persisted = self
            .rpc
            .lifecycle_persist(rpc_context(), candidate.lease, None)
            .await??;
        require_status(&persisted, LifecycleOperationStatus::Pending, "persist")?;
        let committed = self
            .rpc
            .lifecycle_commit(rpc_context(), candidate.lease, candidate.checksum, None)
            .await??;
        require_status(&committed, LifecycleOperationStatus::Pending, "commit")
    }

    async fn publish(&self, candidate: Candidate) -> AppResult<LifecycleOperationResult> {
        let published = self
            .rpc
            .lifecycle_publish(rpc_context(), candidate.lease, None)
            .await??;
        require_status(&published, LifecycleOperationStatus::Success, "publish")?;
        Ok(published)
    }

    async fn finish_direct(&self, candidate: Candidate) -> AppResult<LifecycleOperationResult> {
        self.persist_commit(candidate).await?;
        self.publish(candidate).await
    }

    async fn write_direct(
        &self,
        op_id: u64,
        file_id: u64,
        range: LogicalRange,
        data: &[u8],
    ) -> AppResult<LifecycleOperationResult> {
        let epoch = self.audit().await?.layout_epoch;
        let candidate = self
            .begin_direct(op_id, file_id, range, epoch, data)
            .await?;
        self.finish_direct(candidate).await
    }

    async fn read(
        &self,
        file_id: u64,
        range: LogicalRange,
    ) -> AppResult<Option<LifecycleReadResult>> {
        if self.direct_read {
            return self.read_direct(file_id, range).await;
        }
        match self
            .rpc
            .lifecycle_read(rpc_context(), file_id, range)
            .await?
        {
            Ok(result) => Ok(Some(result)),
            Err(BadfsError::NotFound) => Ok(None),
            Err(error) => Err(Box::new(error)),
        }
    }

    async fn read_direct(
        &self,
        file_id: u64,
        range: LogicalRange,
    ) -> AppResult<Option<LifecycleReadResult>> {
        let trace = self
            .direct_read_trace
            .as_ref()
            .ok_or_else(|| other_error("direct-read trace is not configured"))?;
        let grant = match self
            .rpc
            .lifecycle_acquire_read(rpc_context(), file_id, range)
            .await?
        {
            Ok(grant) => grant,
            Err(BadfsError::NotFound) => {
                trace.record(json!({
                    "event": "acquire_absent",
                    "process": self.process,
                    "owner": self.owner,
                    "file_id": file_id,
                    "range_offset": range.start,
                    "range_length": range.length,
                    "path": "direct_read",
                }))?;
                return Ok(None);
            }
            Err(error) => return Err(Box::new(error)),
        };
        self.require_direct_read_grant(file_id, range, &grant)?;
        trace.record(direct_read_event("acquire", self, &grant))?;

        let validation = self
            .rpc
            .lifecycle_validate_read(rpc_context(), grant.lease)
            .await??;
        require(
            validation.lease == grant.lease
                && matches!(
                    validation.status,
                    LifecycleReadLeaseStatus::Active | LifecycleReadLeaseStatus::Retired
                ),
            "direct-read validation rejected a published generation",
        )?;
        let mut validation_event = direct_read_event("validate", self, &grant);
        validation_event["lease_status"] = json!(validation.status);
        trace.record(validation_event)?;

        let metadata = std::fs::metadata(&self.pool_path)?;
        let file_type = if metadata.file_type().is_char_device() {
            "character-device"
        } else if metadata.is_file() {
            "regular-file"
        } else {
            "other"
        };
        let mapping = FabricRegionMapping::open_aligned(
            &self.pool_path,
            grant.mapping_offset,
            grant.mapping_length,
            FabricMapAccess::ReadOnly,
            self.map_alignment,
        )?;
        let write_probe = mapping.write(grant.mapping_offset, &[0]);
        require(
            write_probe
                .as_ref()
                .is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied),
            "read-only mapping accepted a write probe",
        )?;
        let mut mmap_event = direct_read_event("mmap", self, &grant);
        mmap_event["mapping_access"] = json!("read_only");
        mmap_event["file_type"] = json!(file_type);
        mmap_event["device_rdev"] = json!(metadata.rdev());
        mmap_event["write_probe_rejected"] = json!(true);
        mmap_event["write_probe_error"] = json!("permission_denied");
        trace.record(mmap_event)?;

        let data = mapping.read(grant.mapping_offset, grant.data_length as usize)?;
        let observed_checksum = fabric_checksum(&data);
        require(
            data.len() == grant.data_length as usize && observed_checksum == grant.checksum,
            "direct-read checksum mismatch",
        )?;
        let mut checksum_event = direct_read_event("checksum", self, &grant);
        checksum_event["observed_checksum"] = json!(observed_checksum);
        checksum_event["checksum_match"] = json!(true);
        trace.record(checksum_event)?;

        mapping.unmap()?;
        trace.record(direct_read_event("unmap", self, &grant))?;
        let release = self
            .rpc
            .lifecycle_release_read(rpc_context(), grant.lease, true)
            .await??;
        require(
            release.lease == grant.lease
                && release.first_release
                && release.completed
                && release.data_length == grant.data_length,
            "direct-read release identity mismatch",
        )?;
        let mut release_event = direct_read_event("release", self, &grant);
        release_event["first_release"] = json!(release.first_release);
        release_event["completed"] = json!(release.completed);
        trace.record(release_event)?;

        Ok(Some(LifecycleReadResult {
            file_id,
            range,
            extent_id: grant.lease.extent_id,
            extent_generation: grant.lease.extent_generation,
            layout_epoch: grant.lease.layout_epoch,
            checksum: grant.checksum,
            data,
        }))
    }

    fn require_direct_read_grant(
        &self,
        file_id: u64,
        range: LogicalRange,
        grant: &LifecycleReadGrant,
    ) -> AppResult<()> {
        require(
            grant.lease.read_lease_id != 0
                && grant.lease.owner == self.owner
                && grant.lease.file_id == file_id
                && grant.lease.range == range
                && grant.region_id == self.region_id
                && grant.data_length == range.length
                && grant.mapping_length >= u64::from(grant.data_length)
                && grant.mapping_offset.is_multiple_of(self.map_alignment)
                && grant.mapping_length.is_multiple_of(self.map_alignment)
                && grant
                    .mapping_offset
                    .checked_add(grant.mapping_length)
                    .is_some_and(|end| end <= self.region_size),
            "direct-read grant identity or mapping geometry mismatch",
        )
    }

    async fn rename(&self, file_id: u64, name: &str) -> AppResult<()> {
        self.rpc
            .lifecycle_rename(rpc_context(), file_id, name.to_owned())
            .await??;
        Ok(())
    }

    async fn truncate(&self, file_id: u64, range: LogicalRange) -> AppResult<()> {
        self.rpc
            .lifecycle_truncate(rpc_context(), file_id, range)
            .await??;
        Ok(())
    }

    async fn unlink(&self, file_id: u64) -> AppResult<()> {
        self.rpc.lifecycle_unlink(rpc_context(), file_id).await??;
        Ok(())
    }

    async fn persist_terminal(&self, candidate: Candidate) -> AppResult<LifecycleOperationResult> {
        Ok(self
            .rpc
            .lifecycle_persist(rpc_context(), candidate.lease, None)
            .await??)
    }

    async fn publish_with_lost_reply(&self, candidate: Candidate) -> AppResult<()> {
        self.persist_commit(candidate).await?;
        let response = self
            .rpc
            .lifecycle_publish(
                rpc_context(),
                candidate.lease,
                Some(LifecycleFailpointSpec::eio(
                    LifecycleFailpoint::AfterPublishBeforeReply,
                    72_001,
                )),
            )
            .await?;
        require(
            matches!(response, Err(BadfsError::Io)),
            "lost publish response did not surface as EIO",
        )?;
        let status = self
            .rpc
            .lifecycle_status(rpc_context(), candidate.lease.op_id)
            .await??;
        require_status(
            &status,
            LifecycleOperationStatus::Success,
            "same-operation status replay",
        )
    }

    async fn release(&self) {
        let _ = self.rpc.release_owner(rpc_context(), self.owner).await;
    }
}

fn direct_read_event(event: &str, client: &HistoryClient, grant: &LifecycleReadGrant) -> Value {
    json!({
        "event": event,
        "path": "direct_read",
        "purpose": "history_observation",
        "process": client.process,
        "owner": client.owner,
        "read_lease_id": grant.lease.read_lease_id,
        "server_epoch": grant.lease.server_epoch,
        "file_id": grant.lease.file_id,
        "range_offset": grant.lease.range.start,
        "range_length": grant.lease.range.length,
        "extent_id": grant.lease.extent_id,
        "extent_generation": grant.lease.extent_generation,
        "layout_epoch": grant.lease.layout_epoch,
        "region_id": grant.region_id.to_string(),
        "mapping_offset": grant.mapping_offset,
        "mapping_length": grant.mapping_length,
        "data_length": grant.data_length,
        "checksum": grant.checksum,
    })
}

#[derive(Serialize)]
struct CaseSummary {
    name: String,
    positive_history: String,
    negative_history: String,
    negative_mutation: String,
}

#[derive(Clone, Copy, Serialize)]
struct ConcurrencyParticipant {
    process: u64,
    owner: u64,
    op_id: u64,
}

#[derive(Clone, Serialize)]
struct ConcurrencyOutcome {
    process: u64,
    owner: u64,
    op_id: u64,
    status: &'static str,
    error: String,
}

#[derive(Serialize)]
struct ConcurrencyWitness {
    case: &'static str,
    scope: &'static str,
    rpc: &'static str,
    participants: [ConcurrencyParticipant; 2],
    both_operations_fresh: bool,
    both_pending_before_completion: bool,
    outcomes: [ConcurrencyOutcome; 2],
    winner_process: Option<u64>,
    loser_process: Option<u64>,
    loser_error: Option<&'static str>,
}

#[derive(Serialize)]
struct GeneratorSummary {
    schema_version: &'static str,
    verdict: &'static str,
    owners: BTreeMap<u64, u64>,
    region_id: String,
    pool_size: u64,
    max_extents: usize,
    cases: Vec<CaseSummary>,
    direct_owners: Vec<u64>,
    direct_grants: usize,
    direct_stores: usize,
    direct_read_mode: bool,
    direct_read_observations: usize,
    direct_read_releases: usize,
    direct_read_trace: Option<&'static str>,
    concurrency_schema_version: &'static str,
    concurrency_trace: &'static str,
    concurrency_witnesses: Vec<ConcurrencyWitness>,
    path_stats: FabricPathStats,
    final_audit: LifecycleAudit,
}

struct OperationIds {
    next: u64,
}

impl OperationIds {
    fn new() -> Self {
        Self { next: 1_000 }
    }

    fn take(&mut self) -> u64 {
        let value = self.next;
        self.next += 1;
        value
    }
}

fn participant(client: &HistoryClient, op_id: u64) -> ConcurrencyParticipant {
    ConcurrencyParticipant {
        process: client.process,
        owner: client.owner,
        op_id,
    }
}

fn status_name(status: LifecycleOperationStatus) -> &'static str {
    match status {
        LifecycleOperationStatus::Unknown => "unknown",
        LifecycleOperationStatus::Pending => "pending",
        LifecycleOperationStatus::Success => "success",
        LifecycleOperationStatus::Conflict => "conflict",
        LifecycleOperationStatus::Eio => "eio",
        LifecycleOperationStatus::Stale => "stale",
        LifecycleOperationStatus::NotFound => "not_found",
        LifecycleOperationStatus::Retry => "retry",
    }
}

fn outcome(
    participant: ConcurrencyParticipant,
    status: LifecycleOperationStatus,
    error: impl Into<String>,
) -> ConcurrencyOutcome {
    ConcurrencyOutcome {
        process: participant.process,
        owner: participant.owner,
        op_id: participant.op_id,
        status: status_name(status),
        error: error.into(),
    }
}

async fn poll_once_pending<F: Future>(mut future: Pin<&mut F>) -> bool {
    poll_fn(move |context| Poll::Ready(future.as_mut().poll(context).is_pending())).await
}

// The generator runs on a current-thread runtime. Each initial poll below
// returns to this task without yielding to the transport/server tasks, so both
// client futures must be pending before either completion can be observed.
// This witnesses Tokio request concurrency; the lifecycle state mutex still
// provides the intended server-side linearization.
async fn join_pending_pair<First, Second>(
    trace: &ConcurrencyTrace,
    case: &'static str,
    phase: &'static str,
    participants: [ConcurrencyParticipant; 2],
    first: First,
    second: Second,
) -> AppResult<(First::Output, Second::Output)>
where
    First: Future,
    Second: Future,
{
    trace.record(json!({
        "event": "pair_started",
        "case": case,
        "phase": phase,
        "scope": "tokio_client_rpc_future",
        "participants": participants,
    }))?;
    let mut first = Box::pin(first);
    let mut second = Box::pin(second);
    require(
        poll_once_pending(first.as_mut()).await,
        format!("{case}/{phase} first RPC future completed before its concurrency peer entered"),
    )?;
    trace.record(json!({
        "event": "rpc_pending",
        "case": case,
        "phase": phase,
        "process": participants[0].process,
        "owner": participants[0].owner,
        "op_id": participants[0].op_id,
    }))?;
    require(
        poll_once_pending(second.as_mut()).await,
        format!("{case}/{phase} second RPC future completed before both were pending"),
    )?;
    trace.record(json!({
        "event": "rpc_pending",
        "case": case,
        "phase": phase,
        "process": participants[1].process,
        "owner": participants[1].owner,
        "op_id": participants[1].op_id,
    }))?;
    Ok(tokio::join!(first.as_mut(), second.as_mut()))
}

fn record_pair_completion(
    trace: &ConcurrencyTrace,
    case: &'static str,
    phase: &'static str,
    outcomes: &[ConcurrencyOutcome; 2],
) -> AppResult<()> {
    trace.record(json!({
        "event": "pair_completed",
        "case": case,
        "phase": phase,
        "outcomes": outcomes,
    }))?;
    Ok(())
}

async fn record_write(
    history: &mut History,
    client: &HistoryClient,
    ids: &mut OperationIds,
    file_id: u64,
    range: LogicalRange,
    key: &str,
    value: &str,
) -> AppResult<()> {
    let mops = vec![Mop::write(key, Atom::text(value))];
    history.invoke(client.process, mops.clone());
    let result = client
        .write_direct(ids.take(), file_id, range, value.as_bytes())
        .await?;
    require_status(&result, LifecycleOperationStatus::Success, "recorded write")?;
    history.ok(client.process, mops);
    Ok(())
}

fn record_read(history: &mut History, process: u64, key: &str, observed: Atom) {
    history.invoke(process, vec![Mop::read(key, Atom::Nil)]);
    history.ok(process, vec![Mop::read(key, observed)]);
}

fn require_data(result: Option<LifecycleReadResult>, expected: &[u8]) -> AppResult<()> {
    let result = result.ok_or_else(|| other_error("expected published data, observed absence"))?;
    require(result.data == expected, "published data mismatch")
}

fn save_case(
    output: &Path,
    summaries: &mut Vec<CaseSummary>,
    name: &str,
    positive: &History,
    negative: &History,
    negative_mutation: &str,
) -> AppResult<()> {
    let positive_relative = format!("histories/positive/{name}.edn");
    let negative_relative = format!("histories/negative/{name}.edn");
    positive.write_edn(&output.join(&positive_relative))?;
    negative.write_edn(&output.join(&negative_relative))?;
    summaries.push(CaseSummary {
        name: name.to_owned(),
        positive_history: positive_relative,
        negative_history: negative_relative,
        negative_mutation: negative_mutation.to_owned(),
    });
    Ok(())
}

async fn disjoint_case(
    output: &Path,
    summaries: &mut Vec<CaseSummary>,
    concurrency: &ConcurrencyTrace,
    concurrency_witnesses: &mut Vec<ConcurrencyWitness>,
    a: &HistoryClient,
    b: &HistoryClient,
    ids: &mut OperationIds,
) -> AppResult<()> {
    let file_id = 101;
    let first = LogicalRange::new(0, 4)?;
    let second = LogicalRange::new(4, 4)?;
    a.ensure_file(file_id, "disjoint").await?;
    let mut history = History::default();
    record_write(&mut history, a, ids, file_id, first, "disjoint-r0", "d000").await?;
    record_write(&mut history, b, ids, file_id, second, "disjoint-r1", "e000").await?;

    let epoch = a.audit().await?.layout_epoch;
    let first_mops = vec![Mop::write("disjoint-r0", Atom::text("d111"))];
    let second_mops = vec![Mop::write("disjoint-r1", Atom::text("e222"))];
    let first_op_id = ids.take();
    let second_op_id = ids.take();
    let participants = [participant(a, first_op_id), participant(b, second_op_id)];
    history.invoke(a.process, first_mops.clone());
    history.invoke(b.process, second_mops.clone());
    let (first_candidate, second_candidate) = join_pending_pair(
        concurrency,
        "disjoint-direct",
        "begin_direct",
        participants,
        a.begin_direct(first_op_id, file_id, first, epoch, b"d111"),
        b.begin_direct(second_op_id, file_id, second, epoch, b"e222"),
    )
    .await?;
    let first_candidate = first_candidate?;
    let second_candidate = second_candidate?;
    let begin_outcomes = [
        outcome(participants[0], LifecycleOperationStatus::Pending, ""),
        outcome(participants[1], LifecycleOperationStatus::Pending, ""),
    ];
    record_pair_completion(
        concurrency,
        "disjoint-direct",
        "begin_direct",
        &begin_outcomes,
    )?;
    let (first_result, second_result) = join_pending_pair(
        concurrency,
        "disjoint-direct",
        "finish_direct",
        participants,
        a.finish_direct(first_candidate),
        b.finish_direct(second_candidate),
    )
    .await?;
    let first_result = first_result?;
    let second_result = second_result?;
    require_status(
        &first_result,
        LifecycleOperationStatus::Success,
        "first concurrent disjoint write",
    )?;
    require_status(
        &second_result,
        LifecycleOperationStatus::Success,
        "second concurrent disjoint write",
    )?;
    let final_outcomes = [
        outcome(participants[0], first_result.status, &first_result.error),
        outcome(participants[1], second_result.status, &second_result.error),
    ];
    record_pair_completion(
        concurrency,
        "disjoint-direct",
        "finish_direct",
        &final_outcomes,
    )?;
    history.ok(b.process, second_mops);
    history.ok(a.process, first_mops);
    concurrency_witnesses.push(ConcurrencyWitness {
        case: "disjoint-direct",
        scope: "tokio_client_rpc_future",
        rpc: "lifecycle_direct_write",
        participants,
        both_operations_fresh: true,
        both_pending_before_completion: true,
        outcomes: final_outcomes,
        winner_process: None,
        loser_process: None,
        loser_error: None,
    });

    history.invoke(
        b.process,
        vec![
            Mop::read("disjoint-r0", Atom::Nil),
            Mop::read("disjoint-r1", Atom::Nil),
        ],
    );
    let observed_first = b.read(file_id, first).await?;
    let observed_second = b.read(file_id, second).await?;
    require_data(observed_first, b"d111")?;
    require_data(observed_second, b"e222")?;
    history.ok(
        b.process,
        vec![
            Mop::read("disjoint-r0", Atom::text("d111")),
            Mop::read("disjoint-r1", Atom::text("e222")),
        ],
    );

    let mut negative = history.clone();
    negative.replace_last_ok_read("disjoint-r1", Atom::text("e000"))?;
    save_case(
        output,
        summaries,
        "disjoint-direct",
        &history,
        &negative,
        "observe_stale_disjoint_value_after_both_writes",
    )
}

async fn overlap_case(
    output: &Path,
    summaries: &mut Vec<CaseSummary>,
    concurrency: &ConcurrencyTrace,
    concurrency_witnesses: &mut Vec<ConcurrencyWitness>,
    a: &HistoryClient,
    b: &HistoryClient,
    ids: &mut OperationIds,
) -> AppResult<()> {
    let file_id = 102;
    let range = LogicalRange::new(0, 4)?;
    a.ensure_file(file_id, "overlap").await?;
    let mut history = History::default();
    record_write(&mut history, a, ids, file_id, range, "overlap-r0", "o000").await?;

    let epoch = a.audit().await?.layout_epoch;
    let a_mops = vec![Mop::write("overlap-r0", Atom::text("o111"))];
    let b_mops = vec![Mop::write("overlap-r0", Atom::text("o222"))];
    let a_op_id = ids.take();
    let b_op_id = ids.take();
    let participants = [participant(a, a_op_id), participant(b, b_op_id)];
    history.invoke(a.process, a_mops.clone());
    history.invoke(b.process, b_mops.clone());
    // Both operation IDs are fresh and the range has no candidate before this
    // pair starts. The state mutex may linearize the two reserve handlers in
    // either order; exactly one must create the candidate and the other must
    // observe a range conflict.
    let (a_reserved, b_reserved) = join_pending_pair(
        concurrency,
        "overlap-conflict",
        "reserve",
        participants,
        a.reserve(a_op_id, file_id, range, epoch),
        b.reserve(b_op_id, file_id, range, epoch),
    )
    .await?;
    let a_reserved = a_reserved?;
    let b_reserved = b_reserved?;
    let reserve_outcomes = [
        outcome(participants[0], a_reserved.status, &a_reserved.error),
        outcome(participants[1], b_reserved.status, &b_reserved.error),
    ];
    let (winner, winner_reserved, winner_mops, winner_value, loser, loser_mops, loser_value) =
        match (a_reserved.status, b_reserved.status) {
            (LifecycleOperationStatus::Pending, LifecycleOperationStatus::Conflict) => {
                require(
                    b_reserved.error == "range_conflict",
                    "concurrent overlapping loser did not report range_conflict",
                )?;
                (a, a_reserved, a_mops, b"o111", b, b_mops, "o222")
            }
            (LifecycleOperationStatus::Conflict, LifecycleOperationStatus::Pending) => {
                require(
                    a_reserved.error == "range_conflict",
                    "concurrent overlapping loser did not report range_conflict",
                )?;
                (b, b_reserved, b_mops, b"o222", a, a_mops, "o111")
            }
            _ => {
                return Err(other_error(
                    "fresh overlapping reserves did not produce one pending winner and one conflict loser",
                ))
            }
        };
    record_pair_completion(
        concurrency,
        "overlap-conflict",
        "reserve",
        &reserve_outcomes,
    )?;
    history.fail(loser.process, loser_mops);
    let winner_lease = winner_reserved
        .lease()
        .ok_or_else(|| other_error("fresh overlapping winner did not return a lease"))?;
    let winner_candidate = winner
        .prepare_reserved_direct(winner_lease, winner_value)
        .await?;
    let winner_completion = winner.finish_direct(winner_candidate).await?;
    require_status(
        &winner_completion,
        LifecycleOperationStatus::Success,
        "concurrent overlapping winner",
    )?;
    history.ok(winner.process, winner_mops);
    let observed = loser.read(file_id, range).await?;
    require_data(observed, winner_value)?;
    record_read(
        &mut history,
        loser.process,
        "overlap-r0",
        Atom::text(std::str::from_utf8(winner_value)?),
    );
    concurrency_witnesses.push(ConcurrencyWitness {
        case: "overlap-conflict",
        scope: "tokio_client_rpc_future",
        rpc: "lifecycle_reserve",
        participants,
        both_operations_fresh: true,
        both_pending_before_completion: true,
        outcomes: reserve_outcomes,
        winner_process: Some(winner.process),
        loser_process: Some(loser.process),
        loser_error: Some("range_conflict"),
    });

    let mut negative = history.clone();
    negative.replace_last_ok_read("overlap-r0", Atom::text(loser_value))?;
    save_case(
        output,
        summaries,
        "overlap-conflict",
        &history,
        &negative,
        "observe_rejected_writer",
    )
}

async fn visibility_case(
    output: &Path,
    summaries: &mut Vec<CaseSummary>,
    a: &HistoryClient,
    b: &HistoryClient,
    ids: &mut OperationIds,
) -> AppResult<()> {
    let file_id = VISIBILITY_FILE_ID;
    let range = LogicalRange::new(0, 4)?;
    a.ensure_file(file_id, "visibility").await?;
    let mut history = History::default();
    record_write(
        &mut history,
        a,
        ids,
        file_id,
        range,
        "visibility-r0",
        "v000",
    )
    .await?;

    let write_mops = vec![Mop::write("visibility-r0", Atom::text("v111"))];
    history.invoke(a.process, write_mops.clone());
    let epoch = a.audit().await?.layout_epoch;
    let candidate = a
        .begin_direct(ids.take(), file_id, range, epoch, b"v111")
        .await?;
    a.persist_commit(candidate).await?;

    let old = b.read(file_id, range).await?;
    require_data(old, b"v000")?;
    record_read(&mut history, b.process, "visibility-r0", Atom::text("v000"));
    a.publish(candidate).await?;
    history.ok(a.process, write_mops);
    let new = b.read(file_id, range).await?;
    require_data(new, b"v111")?;
    record_read(&mut history, b.process, "visibility-r0", Atom::text("v111"));

    let mut negative = history.clone();
    negative.replace_last_ok_read("visibility-r0", Atom::text("v000"))?;
    save_case(
        output,
        summaries,
        "publication-visibility",
        &history,
        &negative,
        "retain_old_value_after_completed_publish",
    )
}

async fn rename_case(
    output: &Path,
    summaries: &mut Vec<CaseSummary>,
    a: &HistoryClient,
    b: &HistoryClient,
    ids: &mut OperationIds,
) -> AppResult<()> {
    let file_id = 104;
    let range = LogicalRange::new(0, 4)?;
    a.ensure_file(file_id, "rename-before").await?;
    let mut history = History::default();
    let name_init = vec![
        Mop::write("rename-name", Atom::text("rename-before")),
        Mop::write("rename-r0", Atom::keyword("absent")),
    ];
    history.invoke(a.process, name_init.clone());
    let initial_info = a.file_info(file_id).await?;
    require(
        initial_info.exists
            && initial_info.file_id == file_id
            && initial_info.name == "rename-before",
        "initial rename file info mismatch",
    )?;
    require(
        a.read(file_id, range).await?.is_none(),
        "new rename file unexpectedly had published data",
    )?;
    history.ok(a.process, name_init);
    record_write(&mut history, a, ids, file_id, range, "rename-r0", "n000").await?;

    history.invoke(
        b.process,
        vec![
            Mop::read("rename-name", Atom::Nil),
            Mop::write("rename-name", Atom::text("rename-after")),
        ],
    );
    b.rename(file_id, "rename-after").await?;
    let renamed = a.file_info(file_id).await?;
    require(
        renamed.exists
            && renamed.file_id == initial_info.file_id
            && renamed.name == "rename-after"
            && renamed.namespace_epoch > initial_info.namespace_epoch,
        "renamed file info mismatch",
    )?;
    history.ok(
        b.process,
        vec![
            Mop::read("rename-name", Atom::text("rename-before")),
            Mop::write("rename-name", Atom::text("rename-after")),
        ],
    );
    let data = a.read(file_id, range).await?;
    require_data(data, b"n000")?;
    history.invoke(
        a.process,
        vec![
            Mop::read("rename-name", Atom::Nil),
            Mop::read("rename-r0", Atom::Nil),
        ],
    );
    history.ok(
        a.process,
        vec![
            Mop::read("rename-name", Atom::text("rename-after")),
            Mop::read("rename-r0", Atom::text("n000")),
        ],
    );

    let mut negative = history.clone();
    negative.replace_last_ok_read("rename-r0", Atom::keyword("absent"))?;
    save_case(
        output,
        summaries,
        "rename-stable-id",
        &history,
        &negative,
        "lose_data_after_rename",
    )
}

async fn truncate_case(
    output: &Path,
    summaries: &mut Vec<CaseSummary>,
    a: &HistoryClient,
    b: &HistoryClient,
    ids: &mut OperationIds,
) -> AppResult<()> {
    let file_id = 105;
    let range = LogicalRange::new(0, 4)?;
    a.ensure_file(file_id, "truncate").await?;
    let mut history = History::default();
    record_write(&mut history, a, ids, file_id, range, "truncate-r0", "t000").await?;

    let writer_mops = vec![Mop::write("truncate-r0", Atom::text("t111"))];
    history.invoke(a.process, writer_mops.clone());
    let epoch = a.audit().await?.layout_epoch;
    let candidate = a
        .begin_direct(ids.take(), file_id, range, epoch, b"t111")
        .await?;
    let truncate_mops = vec![Mop::write("truncate-r0", Atom::keyword("absent"))];
    history.invoke(b.process, truncate_mops.clone());
    b.truncate(file_id, range).await?;
    history.ok(b.process, truncate_mops);
    let stale = a.persist_terminal(candidate).await?;
    require_status(
        &stale,
        LifecycleOperationStatus::Stale,
        "truncate stale candidate",
    )?;
    history.fail(a.process, writer_mops);
    require(
        a.read(file_id, range).await?.is_none(),
        "truncate left published data",
    )?;
    record_read(
        &mut history,
        a.process,
        "truncate-r0",
        Atom::keyword("absent"),
    );

    let mut negative = history.clone();
    negative.replace_last_ok_read("truncate-r0", Atom::text("t000"))?;
    save_case(
        output,
        summaries,
        "truncate-invalidates",
        &history,
        &negative,
        "expose_retired_data_after_truncate",
    )
}

async fn unlink_case(
    output: &Path,
    summaries: &mut Vec<CaseSummary>,
    a: &HistoryClient,
    b: &HistoryClient,
    ids: &mut OperationIds,
) -> AppResult<()> {
    let file_id = 106;
    let first = LogicalRange::new(0, 4)?;
    let second = LogicalRange::new(4, 4)?;
    a.ensure_file(file_id, "unlink").await?;
    let mut history = History::default();
    let exists_init = vec![Mop::write("unlink-exists", Atom::Bool(true))];
    history.invoke(a.process, exists_init.clone());
    let initial = a.file_info(file_id).await?;
    require(
        initial.exists && initial.file_id == file_id,
        "unlink file was not created",
    )?;
    history.ok(a.process, exists_init);
    record_write(&mut history, a, ids, file_id, first, "unlink-r0", "u000").await?;
    record_write(&mut history, b, ids, file_id, second, "unlink-r1", "u001").await?;

    let writer_mops = vec![Mop::write("unlink-r0", Atom::text("u111"))];
    history.invoke(a.process, writer_mops.clone());
    let epoch = a.audit().await?.layout_epoch;
    let candidate = a
        .begin_direct(ids.take(), file_id, first, epoch, b"u111")
        .await?;
    let unlink_mops = vec![
        Mop::write("unlink-exists", Atom::Bool(false)),
        Mop::write("unlink-r0", Atom::keyword("absent")),
        Mop::write("unlink-r1", Atom::keyword("absent")),
    ];
    history.invoke(b.process, unlink_mops.clone());
    b.unlink(file_id).await?;
    let unlinked = b.file_info(file_id).await?;
    require(
        !unlinked.exists
            && unlinked.file_id == initial.file_id
            && unlinked.namespace_epoch > initial.namespace_epoch,
        "unlink file info remained live",
    )?;
    history.ok(b.process, unlink_mops);
    let stale = a.persist_terminal(candidate).await?;
    require_status(
        &stale,
        LifecycleOperationStatus::Stale,
        "unlink stale candidate",
    )?;
    history.fail(a.process, writer_mops);
    require(
        a.read(file_id, first).await?.is_none(),
        "unlink left first range",
    )?;
    require(
        a.read(file_id, second).await?.is_none(),
        "unlink left second range",
    )?;
    history.invoke(
        a.process,
        vec![
            Mop::read("unlink-exists", Atom::Nil),
            Mop::read("unlink-r0", Atom::Nil),
            Mop::read("unlink-r1", Atom::Nil),
        ],
    );
    history.ok(
        a.process,
        vec![
            Mop::read("unlink-exists", Atom::Bool(false)),
            Mop::read("unlink-r0", Atom::keyword("absent")),
            Mop::read("unlink-r1", Atom::keyword("absent")),
        ],
    );

    let mut negative = history.clone();
    negative.replace_last_ok_read("unlink-r1", Atom::text("u001"))?;
    save_case(
        output,
        summaries,
        "unlink-invalidates",
        &history,
        &negative,
        "expose_data_after_unlink",
    )
}

async fn lost_reply_case(
    output: &Path,
    summaries: &mut Vec<CaseSummary>,
    a: &HistoryClient,
    b: &HistoryClient,
    ids: &mut OperationIds,
) -> AppResult<()> {
    let file_id = 107;
    let range = LogicalRange::new(0, 4)?;
    a.ensure_file(file_id, "lost-reply").await?;
    let mut history = History::default();
    record_write(
        &mut history,
        a,
        ids,
        file_id,
        range,
        "lost-reply-r0",
        "l000",
    )
    .await?;

    let write_mops = vec![Mop::write("lost-reply-r0", Atom::text("l111"))];
    history.invoke(a.process, write_mops.clone());
    let epoch = a.audit().await?.layout_epoch;
    let candidate = a
        .begin_direct(ids.take(), file_id, range, epoch, b"l111")
        .await?;
    a.publish_with_lost_reply(candidate).await?;
    history.ok(a.process, write_mops);
    let observed = b.read(file_id, range).await?;
    require_data(observed, b"l111")?;
    record_read(&mut history, b.process, "lost-reply-r0", Atom::text("l111"));

    let mut negative = history.clone();
    negative.mark_last_write_failed("lost-reply-r0")?;
    save_case(
        output,
        summaries,
        "lost-publish-reply",
        &history,
        &negative,
        "mark_recovered_publish_definitely_failed",
    )
}

fn inspect_trace(
    path: &Path,
    lost_op_id: u64,
    direct_read: bool,
) -> AppResult<(Vec<u64>, usize, usize, usize, usize)> {
    let contents = std::fs::read_to_string(path)?;
    let mut direct_grant_owners = BTreeSet::new();
    let mut direct_store_owners = BTreeSet::new();
    let mut grant_owners = BTreeMap::<(u64, u64), u64>::new();
    let mut direct_grants = 0;
    let mut direct_stores = 0;
    let mut direct_read_grants = 0;
    let mut direct_read_releases = 0;
    let mut events = BTreeSet::new();
    let mut visibility_events = Vec::<(u64, String, u64)>::new();
    let mut overlap_conflict = false;
    let mut status_replay = false;
    for line in contents.lines().filter(|line| !line.is_empty()) {
        let event: Value = serde_json::from_str(line)?;
        let event_name = event["event"].as_str().unwrap_or_default().to_owned();
        events.insert(event_name.clone());
        let owner = event["owner"].as_u64().unwrap_or(0);
        let file_id = event["file_id"].as_u64().unwrap_or(0);
        let op_id = event["op_id"].as_u64().unwrap_or(0);
        let sequence = event["seq"].as_u64().unwrap_or(0);
        if file_id == VISIBILITY_FILE_ID {
            visibility_events.push((sequence, event_name.clone(), op_id));
        }
        if event_name == "grant_direct" {
            direct_grants += 1;
            require(owner != 0, "direct grant had no owner")?;
            direct_grant_owners.insert(owner);
            let key = (
                event["extent_id"].as_u64().unwrap_or(0),
                event["extent_generation"].as_u64().unwrap_or(0),
            );
            if let Some(previous) = grant_owners.insert(key, owner) {
                require(previous == owner, "extent generation crossed owners")?;
            }
        }
        if event_name == "store_direct" {
            direct_stores += 1;
            require(
                event["fenced"].as_bool() == Some(true),
                "direct store lacked software fence",
            )?;
            direct_store_owners.insert(owner);
        }
        if event_name == "grant_direct_read" {
            direct_read_grants += 1;
        }
        if event_name == "release_direct_read" {
            direct_read_releases += 1;
        }
        if event_name == "reserve_rejected" && event["error"].as_str() == Some("range_conflict") {
            overlap_conflict = true;
        }
        if event_name == "status" && event["op_id"].as_u64() == Some(lost_op_id) {
            status_replay = true;
        }
        require(
            event_name != "reclaim" && event_name != "reuse",
            "cross-owner reuse is outside this history gate",
        )?;
    }
    for required in ["rename", "truncate", "unlink"] {
        require(
            events.contains(required),
            format!("trace is missing {required}"),
        )?;
    }
    if direct_read {
        require(
            !events.contains("read")
                && events.contains("grant_direct_read")
                && events.contains("release_direct_read"),
            "direct-read history used Blob read or missed read-lease transitions",
        )?;
        require(
            direct_read_grants > 0 && direct_read_grants == direct_read_releases,
            "direct-read grant/release counts diverged",
        )?;
    } else {
        require(events.contains("read"), "trace is missing Blob reads")?;
        require(
            direct_read_grants == 0 && direct_read_releases == 0,
            "Blob history unexpectedly used direct-read leases",
        )?;
    }
    require(
        overlap_conflict,
        "trace is missing the overlapping reserve conflict",
    )?;
    require(
        status_replay,
        "trace is missing same-operation status replay",
    )?;
    require(
        direct_grant_owners == BTreeSet::from([OWNER_A, OWNER_B])
            && direct_store_owners == BTreeSet::from([OWNER_A, OWNER_B]),
        "both owners did not execute direct grants and stores",
    )?;
    require(
        direct_grants == direct_stores,
        "direct grant/store counts diverged",
    )?;
    let visibility_op_id = visibility_events
        .iter()
        .filter(|(_, event, _)| event == "commit")
        .map(|(_, _, op_id)| *op_id)
        .max()
        .ok_or_else(|| other_error("visibility trace is missing candidate commit"))?;
    let visibility_commit = visibility_events
        .iter()
        .find(|(_, event, op_id)| event == "commit" && *op_id == visibility_op_id)
        .map(|(sequence, _, _)| *sequence)
        .ok_or_else(|| other_error("visibility trace is missing candidate commit sequence"))?;
    let visibility_publish = visibility_events
        .iter()
        .find(|(_, event, op_id)| event == "publish" && *op_id == visibility_op_id)
        .map(|(sequence, _, _)| *sequence)
        .ok_or_else(|| other_error("visibility trace is missing candidate publication"))?;
    let read_event = if direct_read {
        "grant_direct_read"
    } else {
        "read"
    };
    let old_read_before_publish = visibility_events.iter().any(|(sequence, event, op_id)| {
        event == read_event
            && *op_id != visibility_op_id
            && visibility_commit < *sequence
            && *sequence < visibility_publish
    });
    let new_read_after_publish = visibility_events.iter().any(|(sequence, event, op_id)| {
        event == read_event && *op_id == visibility_op_id && visibility_publish < *sequence
    });
    require(
        old_read_before_publish && new_read_after_publish,
        "visibility trace did not bracket publication with old/new reads",
    )?;
    Ok((
        direct_grant_owners.into_iter().collect(),
        direct_grants,
        direct_stores,
        direct_read_grants,
        direct_read_releases,
    ))
}

fn server_config(
    root: &Path,
    pool_path: &Path,
    trace_path: &Path,
    region_id: FabricRegionId,
    direct_read: bool,
) -> ServerConfig {
    ServerConfig {
        backend_kind: BackendKind::Memory,
        data_dir: Some(root.to_path_buf()),
        cxl_device: None,
        cxl_pool_size: 0,
        cxl_window_size_blocks: 1,
        cxl_max_windows: 1,
        cxl_map_alignment: 4096,
        cxl_persist_mode: CxlPersistMode::Msync,
        cxl_persist_helper: None,
        cxl_persist_timeout_ms: 5000,
        cxl_persist_trace_path: None,
        fabric_region_id: Some(region_id),
        fabric_region_size: POOL_SIZE,
        fabric_device: None,
        fabric_slot_size: 4096,
        staged_io: false,
        batched_io: false,
        lifecycle_blob: true,
        lifecycle_direct_final: true,
        lifecycle_direct_read: direct_read,
        lifecycle_device: Some(pool_path.display().to_string()),
        lifecycle_pool_size: POOL_SIZE,
        lifecycle_max_extents: MAX_EXTENTS,
        lifecycle_failpoints: true,
        lifecycle_trace_path: Some(trace_path.to_path_buf()),
        lifecycle_run_id: "lifecycle-multiclient".to_owned(),
        lifecycle_device_required: false,
        lifecycle_direct_required: false,
        lifecycle_direct_read_required: false,
        persistent_cxl_g3_required: false,
        persistent_cxl_g3_contract: None,
        root_uid: 0,
        root_gid: 0,
        root_mode: 0o755,
        snapshot_after: 10_000,
        wal_enabled: false,
    }
}

async fn serve(listener: tokio::net::TcpListener, handler: BadfsServer) -> AppResult<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let channel = server::BaseChannel::with_defaults(transport);
        let connection = handler.for_connection_for_test();
        tokio::spawn(async move {
            channel.execute(connection.clone().serve()).await;
            if let Err(error) = connection.finish_connection().await {
                log::error!("connection cleanup failed: {}", error);
            }
        });
    }
}

struct RunOptions {
    output: PathBuf,
    server_from_env: bool,
    direct_read: bool,
}

fn parse_options() -> AppResult<RunOptions> {
    let mut args = std::env::args_os().skip(1);
    let flag = args.next().ok_or_else(|| {
        other_error(
            "usage: badfs-lifecycle-multiclient --output-dir PATH [--server-from-env] [--direct-read]",
        )
    })?;
    let path = args
        .next()
        .ok_or_else(|| other_error("missing --output-dir value"))?;
    require(flag == "--output-dir", "expected --output-dir")?;
    let mut server_from_env = false;
    let mut direct_read = false;
    for value in args {
        if value == "--server-from-env" {
            require(!server_from_env, "duplicate --server-from-env")?;
            server_from_env = true;
        } else if value == "--direct-read" {
            require(!direct_read, "duplicate --direct-read")?;
            direct_read = true;
        } else {
            return fail("unexpected extra argument");
        }
    }
    Ok(RunOptions {
        output: PathBuf::from(path),
        server_from_env,
        direct_read,
    })
}

fn prepare_output(path: &Path) -> AppResult<()> {
    if path.exists() {
        require(path.is_dir(), "output path is not a directory")?;
        require(
            path.read_dir()?.next().is_none(),
            "output directory is not empty",
        )?;
    }
    std::fs::create_dir_all(path.join("histories/positive"))?;
    std::fs::create_dir_all(path.join("histories/negative"))?;
    std::fs::create_dir_all(path.join("server"))?;
    Ok(())
}

fn require_status(
    result: &LifecycleOperationResult,
    expected: LifecycleOperationStatus,
    operation: &str,
) -> AppResult<()> {
    require(
        result.status == expected,
        format!(
            "{operation} returned {:?}, expected {:?}: {}",
            result.status, expected, result.error
        ),
    )
}

fn require_keyword(value: &str) -> AppResult<()> {
    require(
        !value.is_empty()
            && value
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || character == '-'),
        format!("invalid EDN keyword {value:?}"),
    )
}

fn require(condition: bool, message: impl Into<String>) -> AppResult<()> {
    if condition {
        Ok(())
    } else {
        fail(message)
    }
}

fn fail<T>(message: impl Into<String>) -> AppResult<T> {
    Err(other_error(message))
}

fn other_error(message: impl Into<String>) -> Box<dyn Error + Send + Sync> {
    Box::new(io::Error::new(io::ErrorKind::Other, message.into()))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> AppResult<()> {
    reject_retired_trusted_direct_final_from_env().map_err(other_error)?;
    let options = parse_options()?;
    let output = options.output;
    prepare_output(&output)?;
    let server_root = output.join("server");
    let trace_path = output.join("trace.jsonl");
    let (config, pool_path, region_id, pool_size, max_extents) = if options.server_from_env {
        let mut config = ServerConfig::from_env();
        let pool_path = config
            .lifecycle_device
            .as_ref()
            .map(PathBuf::from)
            .ok_or_else(|| other_error("server-from-env requires a lifecycle device"))?;
        require(
            pool_path.exists(),
            "configured lifecycle device does not exist",
        )?;
        let region_id = FabricRegionId::derive_from_local_path(&pool_path).map_err(|error| {
            other_error(format!(
                "cannot derive lifecycle region identity from {}: {error}",
                pool_path.display()
            ))
        })?;
        if let Some(expected) = config.fabric_region_id {
            require(
                expected == region_id,
                "configured fabric region identity does not match the lifecycle device",
            )?;
        }
        config.fabric_region_id = Some(region_id);
        require(
            config.lifecycle_device_required && config.lifecycle_direct_required,
            "server-from-env requires strict device and direct selection",
        )?;
        if options.direct_read {
            require(
                config.lifecycle_direct_read && config.lifecycle_direct_read_required,
                "server-from-env direct-read mode requires strict direct-read selection",
            )?;
        }
        require(
            config.cxl_persist_mode == CxlPersistMode::External,
            "server-from-env requires the external persistence provider",
        )?;
        require(
            config.lifecycle_trace_path.as_deref() == Some(trace_path.as_path()),
            "server-from-env lifecycle trace must be inside the output directory",
        )?;
        require(
            config.lifecycle_pool_size > 0 && config.lifecycle_max_extents > 0,
            "server-from-env lifecycle geometry must be non-zero",
        )?;
        let pool_size = config.lifecycle_pool_size;
        let max_extents = config.lifecycle_max_extents;
        (config, pool_path, region_id, pool_size, max_extents)
    } else {
        let pool_path = server_root.join("lifecycle.pool");
        let pool_file = std::fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&pool_path)?;
        pool_file.set_len(POOL_SIZE)?;
        drop(pool_file);
        let region_id = FabricRegionId::derive_from_local_path(&pool_path)?;
        (
            server_config(
                &server_root,
                &pool_path,
                &trace_path,
                region_id,
                options.direct_read,
            ),
            pool_path,
            region_id,
            POOL_SIZE,
            MAX_EXTENTS,
        )
    };
    let map_alignment = u64::try_from(config.cxl_map_alignment)
        .map_err(|_| other_error("mapping alignment does not fit u64"))?;
    let direct_read_trace = if options.direct_read {
        Some(Arc::new(DirectReadTrace::create(
            &output.join("direct-read-trace.jsonl"),
        )?))
    } else {
        None
    };
    let concurrency_trace = ConcurrencyTrace::create(&output.join("concurrency-trace.jsonl"))?;
    let handler = BadfsServer::new(&config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server_task = tokio::spawn(serve(listener, handler));

    let a = HistoryClient::connect(
        address,
        0,
        OWNER_A,
        region_id,
        pool_path.clone(),
        pool_size,
        map_alignment,
        options.direct_read,
        direct_read_trace.clone(),
    )
    .await?;
    let b = HistoryClient::connect(
        address,
        1,
        OWNER_B,
        region_id,
        pool_path.clone(),
        pool_size,
        map_alignment,
        options.direct_read,
        direct_read_trace,
    )
    .await?;
    let mut ids = OperationIds::new();
    let mut cases = Vec::new();
    let mut concurrency_witnesses = Vec::new();
    disjoint_case(
        &output,
        &mut cases,
        &concurrency_trace,
        &mut concurrency_witnesses,
        &a,
        &b,
        &mut ids,
    )
    .await?;
    overlap_case(
        &output,
        &mut cases,
        &concurrency_trace,
        &mut concurrency_witnesses,
        &a,
        &b,
        &mut ids,
    )
    .await?;
    visibility_case(&output, &mut cases, &a, &b, &mut ids).await?;
    rename_case(&output, &mut cases, &a, &b, &mut ids).await?;
    truncate_case(&output, &mut cases, &a, &b, &mut ids).await?;
    unlink_case(&output, &mut cases, &a, &b, &mut ids).await?;
    let lost_op_id = ids.next + 1;
    lost_reply_case(&output, &mut cases, &a, &b, &mut ids).await?;

    let final_audit = a.audit().await?;
    let path_stats = a.rpc.fabric_stats(rpc_context()).await?;
    let (
        direct_owners,
        direct_grants,
        direct_stores,
        direct_read_observations,
        direct_read_releases,
    ) = inspect_trace(&trace_path, lost_op_id, options.direct_read)?;
    require(
        cases.len() == 7,
        "history generator did not produce seven cases",
    )?;
    require(
        concurrency_witnesses.len() == 2
            && concurrency_witnesses[0].case == "disjoint-direct"
            && concurrency_witnesses[1].case == "overlap-conflict"
            && concurrency_witnesses
                .iter()
                .all(|witness| witness.both_pending_before_completion),
        "history generator did not produce the two required concurrency witnesses",
    )?;
    require(
        final_audit.pending_operations == 0
            && final_audit.reusable_extents == 0
            && final_audit.active_read_leases == 0
            && final_audit.backend_live_extents <= max_extents,
        "final lifecycle audit crossed the bounded no-reuse envelope",
    )?;
    if options.direct_read {
        require(
            direct_read_observations > 0
                && direct_read_observations == direct_read_releases
                && path_stats.trusted_direct_read_ops == direct_read_releases as u64
                && path_stats.trusted_direct_read_bytes > 0
                && path_stats.blob_read_ops == 0
                && path_stats.blob_read_bytes == 0,
            "direct-read history path counters or release counts diverged",
        )?;
    }
    let owners = BTreeMap::from([(a.process, a.owner), (b.process, b.owner)]);
    let summary = GeneratorSummary {
        schema_version: if options.direct_read {
            "badfs.lifecycle.multiclient-history.v2"
        } else {
            "badfs.lifecycle.multiclient-history.v1"
        },
        verdict: "accepted",
        owners,
        region_id: region_id.to_string(),
        pool_size,
        max_extents,
        cases,
        direct_owners,
        direct_grants,
        direct_stores,
        direct_read_mode: options.direct_read,
        direct_read_observations,
        direct_read_releases,
        direct_read_trace: options.direct_read.then_some("direct-read-trace.jsonl"),
        concurrency_schema_version: "badfs.lifecycle.concurrency.v1",
        concurrency_trace: "concurrency-trace.jsonl",
        concurrency_witnesses,
        path_stats,
        final_audit,
    };
    std::fs::write(
        output.join("generator-summary.json"),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    let claim_boundary = if options.direct_read {
        "BOUNDED_ONE_SERVER_TWO_CLIENT_DIRECT_READ_CHECKER_INPUT\n\
         Every payload read observation used a published-generation read lease and \
         read-only local mapping. No physical CXL/PMEM persistence, hardware revoke, \
         cross-owner extent reuse, cross-server transaction, IO500, or performance claim.\n"
    } else {
        "BOUNDED_ONE_SERVER_TWO_CLIENT_SOFTWARE_DIRECT_CANDIDATES\n\
         No physical CXL/DAX persistence, hardware revoke, cross-owner extent reuse, \
         default POSIX cutover, cross-server transaction, IO500, or performance claim.\n"
    };
    std::fs::write(output.join("claim-boundary.txt"), claim_boundary)?;
    a.release().await;
    b.release().await;
    server_task.abort();
    let _ = server_task.await;
    println!(
        "{}",
        serde_json::to_string(&json!({
            "verdict": "accepted",
            "cases": 7,
            "direct_owners": [OWNER_A, OWNER_B],
            "direct_read": options.direct_read,
            "direct_read_observations": direct_read_observations,
            "output": output,
        }))?
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rpc_context_uses_the_bounded_history_deadline() {
        let earliest = SystemTime::now() + RPC_TIMEOUT;
        let deadline = rpc_context().deadline;
        let latest = SystemTime::now() + RPC_TIMEOUT;
        assert!(deadline >= earliest);
        assert!(deadline <= latest);
    }
}
