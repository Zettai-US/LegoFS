use super::histogram::{bucket_for, HISTOGRAM_BINS, HISTOGRAM_MIN_NS};
use super::runtime::{ObservationContext, ObservationKey, ProcessIdentity};
use super::schema::{
    ComponentId, ObservationEvent, ObservationMode, ObservationResult, RequestEdge, StageId,
    ARENA_MAGIC, EVENT_RECORD_BYTES, METRIC_SLOTS, SCHEMA_MAJOR, SCHEMA_MINOR,
};
use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};

pub const HEADER_BYTES: usize = 4096;
pub const IDENTITY_RECORD_BYTES: usize = 64;
pub const IDENTITY_RECORDS: usize = 128;
pub const IDENTITY_BASE: usize = HEADER_BYTES;
pub const PRODUCER_BASE: usize = IDENTITY_BASE + IDENTITY_RECORD_BYTES * IDENTITY_RECORDS;
pub const PRODUCER_CONTROL_BYTES: usize = 64;
pub const METRIC_HEADER_BYTES: usize = 104;
pub const METRIC_RECORD_BYTES: usize = METRIC_HEADER_BYTES + HISTOGRAM_BINS * 2;
pub const COMPACT_METRIC_BYTES: usize = 64;
pub const WORKLOAD_METRIC_BYTES: usize = METRIC_SLOTS * METRIC_RECORD_BYTES;
pub const DIAGNOSTIC_METRIC_BYTES: usize = METRIC_SLOTS * COMPACT_METRIC_BYTES;
pub const STARTUP_METRIC_BYTES: usize = StageId::COUNT * COMPACT_METRIC_BYTES;
pub const PRODUCER_STRIDE: usize = align_up(
    PRODUCER_CONTROL_BYTES + WORKLOAD_METRIC_BYTES + DIAGNOSTIC_METRIC_BYTES + STARTUP_METRIC_BYTES,
    HEADER_BYTES,
);

pub const HEADER_FLAGS_OFFSET: usize = 144;
pub const HEADER_EVENT_COUNT_OFFSET: usize = 152;
pub const HEADER_PRODUCER_CLAIMED_OFFSET: usize = 160;
pub const HEADER_PRODUCER_OVERFLOW_OFFSET: usize = 168;
pub const HEADER_IDENTITY_OVERFLOW_OFFSET: usize = 176;
pub const HEADER_EVENT_OVERFLOW_OFFSET: usize = 184;
pub const HEADER_HISTOGRAM_SATURATION_OFFSET: usize = 192;
pub const HEADER_ACTIVE_SCOPES_OFFSET: usize = 200;
pub const HEADER_ACTIVE_REQUESTS_OFFSET: usize = 208;
pub const HEADER_PENDING_PERSISTENCE_OFFSET: usize = 216;
pub const HEADER_ABANDONED_SCOPES_OFFSET: usize = 224;
pub const HEADER_INITIALIZATION_ERROR_OFFSET: usize = 232;
pub const HEADER_EXPORT_ERROR_OFFSET: usize = 240;
pub const HEADER_CLOCK_READS_OFFSET: usize = 248;
pub const HEADER_REQUEST_DIGEST_OFFSET: usize = 256;
pub const HEADER_SCHEMA_DIGEST_OFFSET: usize = 416;

pub const FLAG_INVALID: u64 = 1 << 0;
pub const FLAG_PRODUCER_OVERFLOW: u64 = 1 << 1;
pub const FLAG_IDENTITY_OVERFLOW: u64 = 1 << 2;
pub const FLAG_EVENT_OVERFLOW: u64 = 1 << 3;
pub const FLAG_HISTOGRAM_SATURATION: u64 = 1 << 4;

const TMPFS_MAGIC: u64 = 0x0102_1994;
const RAMFS_MAGIC: u64 = 0x8584_58f6;
const ROOT_METRIC_COUNT: usize = ComponentId::COUNT * 14;
const SEMANTIC_METRIC_BASE: usize = ROOT_METRIC_COUNT;
const STAGE_METRIC_BASE: usize = ROOT_METRIC_COUNT * 2;
const SCHEMA_DIGEST_V1: u64 = 0x942b_9f1d_7697_46ec;

const fn align_up(value: usize, alignment: usize) -> usize {
    (value + alignment - 1) & !(alignment - 1)
}

pub(crate) struct ArenaCreateConfig<'a> {
    pub mode: ObservationMode,
    pub sample_shift: u8,
    pub arena_bytes: usize,
    pub producer_slots: u16,
    pub run_id: &'a str,
    pub directory: &'a Path,
    pub identity: &'a ProcessIdentity,
    pub workload_endpoint_mask: u64,
    pub run_hash: u64,
    pub realtime_ns: u64,
    pub monotonic_ns: u64,
    pub anchor_span_ns: u64,
    pub clock_p50_ns: u64,
    pub clock_p99_ns: u64,
    pub clock_reads: u64,
}

pub(crate) struct MappedArena {
    ptr: NonNull<u8>,
    len: usize,
    path: PathBuf,
    _file: File,
    producer_slots: u16,
    event_base: usize,
    event_capacity_per_producer: usize,
}

unsafe impl Send for MappedArena {}
unsafe impl Sync for MappedArena {}

impl MappedArena {
    pub(crate) fn create(config: ArenaCreateConfig<'_>) -> io::Result<Self> {
        if !cfg!(target_endian = "little") {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "observation-v1 requires a little-endian target",
            ));
        }
        validate_directory(config.directory)?;
        validate_run_id(config.run_id)?;
        if config.producer_slots == 0 || config.producer_slots > 8 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "producer_slots must be in 1..=8",
            ));
        }
        let event_base = align_up(
            PRODUCER_BASE + PRODUCER_STRIDE * config.producer_slots as usize,
            HEADER_BYTES,
        );
        if config.arena_bytes < event_base || config.arena_bytes > 64 * 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "arena is too small for fixed observation-v1 layout",
            ));
        }

        let filename = format!(
            "observation-v1-{}-{}-{}-{}.bin",
            config.run_id,
            config.identity.role.filename_component(),
            config.identity.endpoint_id,
            config.identity.pid
        );
        let path = config.directory.join(filename);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&path)?;
        let cleanup_path = path.clone();
        let result = (|| {
            let metadata = file.metadata()?;
            if !metadata.file_type().is_file() || metadata.nlink() != 1 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "arena must be a single-link regular file",
                ));
            }
            file.set_len(config.arena_bytes as u64)?;
            let raw = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    config.arena_bytes,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED,
                    file.as_raw_fd(),
                    0,
                )
            };
            if raw == libc::MAP_FAILED {
                return Err(io::Error::last_os_error());
            }
            let ptr = NonNull::new(raw.cast::<u8>()).ok_or_else(|| {
                io::Error::new(io::ErrorKind::Other, "mmap returned a null pointer")
            })?;
            let remaining = config.arena_bytes - event_base;
            let event_capacity_per_producer = if config.mode == ObservationMode::Sampled {
                remaining / config.producer_slots as usize / EVENT_RECORD_BYTES
            } else {
                0
            };
            let arena = Self {
                ptr,
                len: config.arena_bytes,
                path,
                _file: file,
                producer_slots: config.producer_slots,
                event_base,
                event_capacity_per_producer,
            };
            arena.initialize_header(&config);
            arena.initialize_identity(config.identity);
            Ok(arena)
        })();
        if result.is_err() {
            let _ = fs::remove_file(cleanup_path);
        }
        result
    }

    fn initialize_header(&self, config: &ArenaCreateConfig<'_>) {
        unsafe {
            std::ptr::copy_nonoverlapping(ARENA_MAGIC.as_ptr(), self.ptr.as_ptr(), 8);
            self.write_u16(8, SCHEMA_MAJOR);
            self.write_u16(10, SCHEMA_MINOR);
            self.write_u16(12, HEADER_BYTES as u16);
            self.write_u16(14, EVENT_RECORD_BYTES as u16);
            self.write_u64(16, self.len as u64);
            self.write_u8(24, config.mode as u8);
            self.write_u8(25, config.mode as u8);
            self.write_u8(26, config.identity.role as u8);
            self.write_u8(27, config.sample_shift);
            self.write_u16(28, config.producer_slots);
            self.write_u16(30, METRIC_SLOTS as u16);
            self.write_u32(32, config.identity.endpoint_id);
            self.write_u32(36, config.identity.pid);
            self.write_u64(40, config.identity.exec_incarnation);
            self.write_u64(48, config.identity.serving_generation);
            self.write_u64(56, config.workload_endpoint_mask);
            self.write_u64(64, config.run_hash);
            self.write_u64(72, config.realtime_ns);
            self.write_u64(80, config.monotonic_ns);
            self.write_u64(88, config.anchor_span_ns);
            self.write_u64(96, config.clock_p50_ns);
            self.write_u64(104, config.clock_p99_ns);
            self.write_u32(112, 1);
            self.write_u32(116, PRODUCER_STRIDE as u32);
            self.write_u64(120, PRODUCER_BASE as u64);
            self.write_u64(128, self.event_base as u64);
            self.write_u64(136, self.event_capacity_per_producer as u64);
            self.write_u64(HEADER_CLOCK_READS_OFFSET, config.clock_reads);
            self.write_u64(HEADER_SCHEMA_DIGEST_OFFSET, SCHEMA_DIGEST_V1);
        }
    }

    fn initialize_identity(&self, identity: &ProcessIdentity) {
        unsafe {
            let base = IDENTITY_BASE;
            self.write_u8(base, identity.role as u8);
            self.write_u32(base + 4, identity.endpoint_id);
            self.write_u32(base + 8, identity.pid);
            self.write_u32(base + 12, identity.mpi_rank.unwrap_or(u32::MAX));
            self.write_u64(base + 16, identity.exec_incarnation);
            self.write_u64(base + 24, identity.serving_generation);
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn event_capacity_per_producer(&self) -> usize {
        self.event_capacity_per_producer
    }

    pub(crate) fn mark_producer(&self, slot: u16, thread_identity: u64) {
        if slot >= self.producer_slots {
            return;
        }
        let base = PRODUCER_BASE + slot as usize * PRODUCER_STRIDE;
        unsafe {
            self.write_u64(base, 1);
            self.write_u64(base + 8, thread_identity);
        }
        self.atomic_add(HEADER_PRODUCER_CLAIMED_OFFSET, 1);
    }

    pub(crate) fn set_trace_sequence(&self, slot: u16, sequence: u64) {
        if slot >= self.producer_slots {
            return;
        }
        let base = PRODUCER_BASE + slot as usize * PRODUCER_STRIDE;
        unsafe { self.write_u64(base + 16, sequence) };
    }

    pub(crate) fn update_metric(
        &self,
        slot: u16,
        context: ObservationContext,
        key: ObservationKey,
        result: ObservationResult,
        duration_ns: u64,
        objects: u64,
        bytes: u64,
    ) {
        if slot >= self.producer_slots {
            return;
        }
        if key.component == ComponentId::StartupRecovery {
            let index = key.stage as usize - 1;
            if index < StageId::COUNT {
                let base = self.startup_metric_base(slot) + index * COMPACT_METRIC_BYTES;
                unsafe { self.update_compact(base, result, duration_ns, objects, bytes) };
            }
            return;
        }

        let component = key.component as usize - 1;
        let root = context.root as usize - 1;
        let semantic = context.semantic as usize - 1;
        let stage = key.stage as usize - 1;
        let indices = [
            component * 14 + root,
            SEMANTIC_METRIC_BASE + component * 14 + semantic,
            STAGE_METRIC_BASE + stage,
        ];
        for index in indices {
            if index < METRIC_SLOTS {
                let base = self.workload_metric_base(slot) + index * METRIC_RECORD_BYTES;
                unsafe {
                    self.update_full(
                        base,
                        context.duration_sampled,
                        result,
                        duration_ns,
                        objects,
                        bytes,
                    )
                };
            }
        }
    }

    pub(crate) fn write_event(&self, slot: u16, event: &ObservationEvent) {
        if slot >= self.producer_slots || self.event_capacity_per_producer == 0 {
            return;
        }
        let control = PRODUCER_BASE + slot as usize * PRODUCER_STRIDE;
        let head = unsafe { self.read_u64(control + 24) as usize };
        if head >= self.event_capacity_per_producer {
            let dropped = unsafe { self.read_u64(control + 32) };
            unsafe { self.write_u64(control + 32, dropped.saturating_add(1)) };
            self.atomic_add(HEADER_EVENT_OVERFLOW_OFFSET, 1);
            self.mark_invalid(FLAG_EVENT_OVERFLOW);
            return;
        }
        let producer_ring_bytes = self.event_capacity_per_producer * EVENT_RECORD_BYTES;
        let offset =
            self.event_base + slot as usize * producer_ring_bytes + head * EVENT_RECORD_BYTES;
        let encoded = event.encode_le();
        unsafe {
            std::ptr::copy_nonoverlapping(
                encoded.as_ptr(),
                self.ptr.as_ptr().add(offset),
                encoded.len(),
            );
            self.write_u64(control + 24, (head + 1) as u64);
        }
        self.atomic_add(HEADER_EVENT_COUNT_OFFSET, 1);
    }

    pub(crate) fn update_request_digest(&self, edge: RequestEdge, hashes: [u64; 2]) {
        let base = HEADER_REQUEST_DIGEST_OFFSET + edge.index() * 40;
        self.atomic_add(base, 1);
        self.atomic_xor(base + 8, hashes[0]);
        self.atomic_xor(base + 16, hashes[1]);
        // A commutative multiset digest needs arithmetic modulo 2^64.
        // Saturation would collapse almost every non-trivial workload to
        // u64::MAX and could no longer distinguish unequal request sets.
        self.atomic_wrapping_add(base + 24, hashes[0]);
        self.atomic_wrapping_add(base + 32, hashes[1]);
    }

    pub(crate) fn mark_invalid(&self, reason_flag: u64) {
        self.atomic_or(HEADER_FLAGS_OFFSET, FLAG_INVALID | reason_flag);
    }

    pub(crate) fn flags(&self) -> u64 {
        self.atomic_load(HEADER_FLAGS_OFFSET)
    }

    pub(crate) fn counter(&self, offset: usize) -> u64 {
        self.atomic_load(offset)
    }

    pub(crate) fn increment_active_scopes(&self) {
        self.atomic_add(HEADER_ACTIVE_SCOPES_OFFSET, 1);
    }

    pub(crate) fn decrement_active_scopes(&self) {
        self.atomic_saturating_sub(HEADER_ACTIVE_SCOPES_OFFSET, 1);
    }

    pub(crate) fn increment_abandoned_scopes(&self) {
        self.atomic_add(HEADER_ABANDONED_SCOPES_OFFSET, 1);
    }

    pub(crate) fn increment_active_requests(&self) {
        self.atomic_add(HEADER_ACTIVE_REQUESTS_OFFSET, 1);
    }

    pub(crate) fn decrement_active_requests(&self) {
        self.atomic_saturating_sub(HEADER_ACTIVE_REQUESTS_OFFSET, 1);
    }

    pub(crate) fn mark_producer_overflow(&self) {
        self.atomic_add(HEADER_PRODUCER_OVERFLOW_OFFSET, 1);
        self.mark_invalid(FLAG_PRODUCER_OVERFLOW);
    }

    fn workload_metric_base(&self, slot: u16) -> usize {
        PRODUCER_BASE + slot as usize * PRODUCER_STRIDE + PRODUCER_CONTROL_BYTES
    }

    fn startup_metric_base(&self, slot: u16) -> usize {
        self.workload_metric_base(slot) + WORKLOAD_METRIC_BYTES + DIAGNOSTIC_METRIC_BYTES
    }

    unsafe fn update_full(
        &self,
        base: usize,
        duration_sampled: bool,
        result: ObservationResult,
        duration_ns: u64,
        objects: u64,
        bytes: u64,
    ) {
        self.add_raw_u64(base, 1);
        self.add_raw_u64(base + 40, objects);
        self.add_raw_u64(base + 48, bytes);
        match result {
            ObservationResult::Success => self.add_raw_u64(base + 56, 1),
            ObservationResult::Retry => self.add_raw_u64(base + 72, 1),
            ObservationResult::Error
            | ObservationResult::Dropped
            | ObservationResult::Cancelled => self.add_raw_u64(base + 64, 1),
        }
        if !duration_sampled {
            return;
        }
        let prior_samples = self.read_u64(base + 8);
        self.write_u64(base + 8, prior_samples.saturating_add(1));
        self.add_raw_u64(base + 16, duration_ns);
        if prior_samples == 0 {
            self.write_u64(base + 24, duration_ns);
            self.write_u64(base + 32, duration_ns);
        } else {
            let prior_min = self.read_u64(base + 24);
            let prior_max = self.read_u64(base + 32);
            self.write_u64(base + 24, prior_min.min(duration_ns));
            self.write_u64(base + 32, prior_max.max(duration_ns));
        }
        if duration_ns < HISTOGRAM_MIN_NS {
            self.add_raw_u64(base + 80, 1);
            return;
        }
        let Some(bucket) = bucket_for(duration_ns) else {
            self.add_raw_u64(base + 88, 1);
            return;
        };
        let bin_offset = base + METRIC_HEADER_BYTES + bucket * 2;
        let value = self.read_u16(bin_offset);
        if value == u16::MAX {
            self.add_raw_u64(base + 96, 1);
            self.atomic_add(HEADER_HISTOGRAM_SATURATION_OFFSET, 1);
            self.mark_invalid(FLAG_HISTOGRAM_SATURATION);
        } else {
            self.write_u16(bin_offset, value + 1);
        }
    }

    unsafe fn update_compact(
        &self,
        base: usize,
        result: ObservationResult,
        duration_ns: u64,
        objects: u64,
        bytes: u64,
    ) {
        let prior = self.read_u64(base);
        self.write_u64(base, prior.saturating_add(1));
        self.add_raw_u64(base + 8, duration_ns);
        if prior == 0 {
            self.write_u64(base + 16, duration_ns);
            self.write_u64(base + 24, duration_ns);
        } else {
            self.write_u64(base + 16, self.read_u64(base + 16).min(duration_ns));
            self.write_u64(base + 24, self.read_u64(base + 24).max(duration_ns));
        }
        self.add_raw_u64(base + 32, objects);
        self.add_raw_u64(base + 40, bytes);
        match result {
            ObservationResult::Retry => self.add_raw_u64(base + 56, 1),
            ObservationResult::Error
            | ObservationResult::Dropped
            | ObservationResult::Cancelled => self.add_raw_u64(base + 48, 1),
            ObservationResult::Success => {}
        }
    }

    fn atomic(&self, offset: usize) -> &AtomicU64 {
        debug_assert_eq!(offset % std::mem::align_of::<AtomicU64>(), 0);
        debug_assert!(offset + 8 <= self.len);
        unsafe { &*(self.ptr.as_ptr().add(offset).cast::<AtomicU64>()) }
    }

    fn atomic_load(&self, offset: usize) -> u64 {
        self.atomic(offset).load(Ordering::Acquire)
    }

    fn atomic_add(&self, offset: usize, value: u64) {
        let _ = self
            .atomic(offset)
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |current| {
                Some(current.saturating_add(value))
            });
    }

    fn atomic_wrapping_add(&self, offset: usize, value: u64) {
        self.atomic(offset).fetch_add(value, Ordering::AcqRel);
    }

    fn atomic_saturating_sub(&self, offset: usize, value: u64) {
        let _ = self
            .atomic(offset)
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |current| {
                Some(current.saturating_sub(value))
            });
    }

    fn atomic_or(&self, offset: usize, value: u64) {
        self.atomic(offset).fetch_or(value, Ordering::AcqRel);
    }

    fn atomic_xor(&self, offset: usize, value: u64) {
        self.atomic(offset).fetch_xor(value, Ordering::AcqRel);
    }

    unsafe fn read_u16(&self, offset: usize) -> u16 {
        u16::from_le(std::ptr::read_unaligned(
            self.ptr.as_ptr().add(offset).cast::<u16>(),
        ))
    }

    unsafe fn read_u64(&self, offset: usize) -> u64 {
        u64::from_le(std::ptr::read_unaligned(
            self.ptr.as_ptr().add(offset).cast::<u64>(),
        ))
    }

    unsafe fn write_u8(&self, offset: usize, value: u8) {
        std::ptr::write(self.ptr.as_ptr().add(offset), value);
    }

    unsafe fn write_u16(&self, offset: usize, value: u16) {
        std::ptr::write_unaligned(self.ptr.as_ptr().add(offset).cast::<u16>(), value.to_le());
    }

    unsafe fn write_u32(&self, offset: usize, value: u32) {
        std::ptr::write_unaligned(self.ptr.as_ptr().add(offset).cast::<u32>(), value.to_le());
    }

    unsafe fn write_u64(&self, offset: usize, value: u64) {
        std::ptr::write_unaligned(self.ptr.as_ptr().add(offset).cast::<u64>(), value.to_le());
    }

    unsafe fn add_raw_u64(&self, offset: usize, value: u64) {
        let prior = self.read_u64(offset);
        self.write_u64(offset, prior.saturating_add(value));
    }
}

impl Drop for MappedArena {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.ptr.as_ptr().cast::<libc::c_void>(), self.len);
        }
    }
}

fn validate_run_id(run_id: &str) -> io::Result<()> {
    let valid = !run_id.is_empty()
        && run_id.len() <= 96
        && run_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'));
    if valid {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "run id must match [A-Za-z0-9._-]{1,96}",
        ))
    }
}

fn validate_directory(directory: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(directory)?;
    if metadata.file_type().is_symlink() || !metadata.file_type().is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "observation directory must be a real directory",
        ));
    }
    let bytes = directory.as_os_str().as_bytes();
    let c_path = CString::new(bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "observation directory contains a NUL byte",
        )
    })?;
    let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statfs(c_path.as_ptr(), &mut stat) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let filesystem_magic = stat.f_type as u64;
    if filesystem_magic != TMPFS_MAGIC && filesystem_magic != RAMFS_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "observation directory is not tmpfs/ramfs",
        ));
    }
    Ok(())
}
