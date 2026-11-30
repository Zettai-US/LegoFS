use super::arena::{
    ArenaCreateConfig, MappedArena, FLAG_INVALID, HEADER_ABANDONED_SCOPES_OFFSET,
    HEADER_ACTIVE_REQUESTS_OFFSET, HEADER_ACTIVE_SCOPES_OFFSET, HEADER_EVENT_COUNT_OFFSET,
    HEADER_EVENT_OVERFLOW_OFFSET, HEADER_HISTOGRAM_SATURATION_OFFSET,
    HEADER_IDENTITY_OVERFLOW_OFFSET, HEADER_PENDING_PERSISTENCE_OFFSET,
    HEADER_PRODUCER_CLAIMED_OFFSET, HEADER_PRODUCER_OVERFLOW_OFFSET,
};
use super::schema::{
    ComponentId, ObservationEvent, ObservationKind, ObservationMode, ObservationResult,
    ProcessRole, RequestEdge, RootSyscallFamily, SemanticOperationFamily, StageId, SCHEMA_MAJOR,
    SCHEMA_MINOR,
};
use serde::{Deserialize, Serialize};
use std::cell::Cell;
use std::convert::TryFrom;
use std::fmt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::Arc;

const TRACE_SEQUENCE_MASK: u64 = (1u64 << 48) - 1;
const TLS_REGISTRY_SIZE: usize = 8;
const TLS_OVERFLOW_SLOT: u16 = u16::MAX;
const DEFAULT_AGGREGATE_BYTES: usize = 12 * 1024 * 1024;
const DEFAULT_SAMPLED_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_PRODUCER_SLOTS: u16 = 8;
const CLOCK_CALIBRATION_SAMPLES: usize = 4096;

static NEXT_OBSERVER_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy)]
struct TlsProducer {
    observer_id: u64,
    slot: u16,
}

const EMPTY_TLS_PRODUCER: TlsProducer = TlsProducer {
    observer_id: 0,
    slot: TLS_OVERFLOW_SLOT,
};

thread_local! {
    static LAST_PRODUCER: Cell<TlsProducer> = Cell::new(EMPTY_TLS_PRODUCER);
    static PRODUCER_REGISTRY: Cell<[TlsProducer; TLS_REGISTRY_SIZE]> =
        Cell::new([EMPTY_TLS_PRODUCER; TLS_REGISTRY_SIZE]);
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ProcessIdentity {
    pub role: ProcessRole,
    pub endpoint_id: u32,
    pub pid: u32,
    pub exec_incarnation: u64,
    pub serving_generation: u64,
    pub mpi_rank: Option<u32>,
}

#[derive(Clone, Debug)]
pub struct ObservationConfig {
    pub mode: ObservationMode,
    pub sample_shift: u8,
    pub arena_bytes: usize,
    pub producer_slots: u16,
    pub run_id: String,
    pub directory: PathBuf,
    pub identity: ProcessIdentity,
    pub workload_endpoint_mask: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RequestIdentity {
    pub peer_process_id: u32,
    pub authority_id: u32,
    pub lane_id: u32,
    pub peer_exec_incarnation: u64,
    pub session_generation: u64,
    pub lane_generation: u64,
    pub request_id: u64,
    pub op_id: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ObservationContext {
    pub trace_id: u64,
    pub root: RootSyscallFamily,
    pub semantic: SemanticOperationFamily,
    pub duration_sampled: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ObservationKey {
    pub component: ComponentId,
    pub stage: StageId,
    pub kind: ObservationKind,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ObservationStatus {
    pub requested_mode: ObservationMode,
    pub effective_mode: ObservationMode,
    pub schema_major: u16,
    pub schema_minor: u16,
    pub clock_backend: String,
    pub clock_p50_ns: u64,
    pub clock_p99_ns: u64,
    pub clock_reads: u64,
    pub arena_path: Option<PathBuf>,
    pub arena_filename: Option<String>,
    pub arena_bytes: usize,
    pub arena_open_count: u64,
    pub producer_slots: u16,
    pub producer_slots_claimed: u64,
    pub producer_overflow: u64,
    pub identity_overflow: u64,
    pub event_count: u64,
    pub event_overflow: u64,
    pub histogram_saturation: u64,
    pub active_scopes: u64,
    pub active_requests: u64,
    pub pending_persistence: u64,
    pub abandoned_scopes: u64,
    pub valid: bool,
    pub initialization_error: Option<String>,
    pub export_error: Option<String>,
    pub validity_reason: String,
}

impl ObservationStatus {
    fn off() -> Self {
        Self {
            requested_mode: ObservationMode::Off,
            effective_mode: ObservationMode::Off,
            schema_major: SCHEMA_MAJOR,
            schema_minor: SCHEMA_MINOR,
            clock_backend: "none".to_owned(),
            clock_p50_ns: 0,
            clock_p99_ns: 0,
            clock_reads: 0,
            arena_path: None,
            arena_filename: None,
            arena_bytes: 0,
            arena_open_count: 0,
            producer_slots: 0,
            producer_slots_claimed: 0,
            producer_overflow: 0,
            identity_overflow: 0,
            event_count: 0,
            event_overflow: 0,
            histogram_saturation: 0,
            active_scopes: 0,
            active_requests: 0,
            pending_persistence: 0,
            abandoned_scopes: 0,
            valid: true,
            initialization_error: None,
            export_error: None,
            validity_reason: "observation_off".to_owned(),
        }
    }
}

#[derive(Clone, Default)]
pub struct ObserverHandle {
    inner: Option<Arc<ObserverInner>>,
}

impl fmt::Debug for ObserverHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ObserverHandle")
            .field(
                "enabled",
                &self
                    .inner
                    .as_ref()
                    .is_some_and(|inner| inner.effective_mode != ObservationMode::Off),
            )
            .finish_non_exhaustive()
    }
}

struct ObserverInner {
    id: u64,
    requested_mode: ObservationMode,
    effective_mode: ObservationMode,
    sample_shift: u8,
    producer_slots: u16,
    next_producer: AtomicU16,
    trace_sequences: [AtomicU64; 8],
    run_hash: u64,
    exec_incarnation: u64,
    workload_endpoint_mask: u64,
    arena: Option<MappedArena>,
    arena_bytes: usize,
    arena_open_count: u64,
    clock_p50_ns: u64,
    clock_p99_ns: u64,
    clock_reads: u64,
    initialization_error: Option<Box<str>>,
}

pub struct ObservationScope {
    inner: Option<Arc<ObserverInner>>,
    context: ObservationContext,
    key: ObservationKey,
    start_ns: Option<u64>,
    finished: bool,
}

impl ObserverHandle {
    pub fn off() -> Self {
        Self { inner: None }
    }

    pub fn initialize(config: ObservationConfig) -> Self {
        if config.mode == ObservationMode::Off {
            return Self::off();
        }
        let requested_mode = config.mode;
        let initialized = initialize_inner(&config);
        match initialized {
            Ok(inner) => Self {
                inner: Some(Arc::new(inner)),
            },
            Err(error) => Self {
                inner: Some(Arc::new(ObserverInner::invalid(
                    requested_mode,
                    config.sample_shift,
                    config.producer_slots,
                    error,
                ))),
            },
        }
    }

    pub fn initialize_from_env(identity: ProcessIdentity) -> Self {
        let Some(mode_value) = crate::env_compat::var_os("LEGOFS_OBSERVATION_MODE") else {
            return Self::off();
        };
        let mode_text = mode_value.to_string_lossy();
        let Some(mode) = ObservationMode::parse(&mode_text) else {
            return Self {
                inner: Some(Arc::new(ObserverInner::invalid(
                    ObservationMode::Off,
                    0,
                    DEFAULT_PRODUCER_SLOTS,
                    format!("invalid LEGOFS_OBSERVATION_MODE={mode_text}"),
                ))),
            };
        };
        if mode == ObservationMode::Off {
            return Self::off();
        }
        let sample_shift = parse_env::<u8>("LEGOFS_OBSERVATION_SAMPLE_SHIFT").unwrap_or(4);
        let arena_bytes = parse_env::<usize>("LEGOFS_OBSERVATION_ARENA_BYTES").unwrap_or(
            if mode == ObservationMode::Sampled {
                DEFAULT_SAMPLED_BYTES
            } else {
                DEFAULT_AGGREGATE_BYTES
            },
        );
        let producer_slots = parse_env::<u16>("LEGOFS_OBSERVATION_PRODUCER_SLOTS").unwrap_or(8);
        let run_id = crate::env_compat::var("LEGOFS_OBSERVATION_RUN_ID").unwrap_or_default();
        let directory = crate::env_compat::var_os("LEGOFS_OBSERVATION_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("/tmp/legofs-observation"));
        let workload_endpoint_mask = crate::env_compat::var("LEGOFS_OBSERVATION_WORKLOAD_ENDPOINTS")
            .ok()
            .and_then(|value| endpoint_mask(&value))
            .unwrap_or(0);
        Self::initialize(ObservationConfig {
            mode,
            sample_shift,
            arena_bytes,
            producer_slots,
            run_id,
            directory,
            identity,
            workload_endpoint_mask,
        })
    }

    pub fn begin_root(&self, root: RootSyscallFamily) -> ObservationContext {
        let semantic = SemanticOperationFamily::from(root);
        let Some(inner) = self.enabled_inner() else {
            return ObservationContext {
                trace_id: 0,
                root,
                semantic,
                duration_sampled: false,
            };
        };
        let Some(slot) = inner.producer_slot() else {
            return ObservationContext {
                trace_id: 0,
                root,
                semantic,
                duration_sampled: false,
            };
        };
        let sequence = match next_trace_sequence(&inner.trace_sequences[slot as usize]) {
            Some(sequence) => sequence,
            None => {
                // Never wrap and reuse an old trace identity. Once exhausted,
                // this producer remains fail-closed for the process lifetime.
                inner.mark_invalid(FLAG_INVALID);
                return ObservationContext {
                    trace_id: 0,
                    root,
                    semantic,
                    duration_sampled: false,
                };
            }
        };
        let Some(trace_id) = trace_id_from_parts(slot, sequence) else {
            inner.mark_invalid(FLAG_INVALID);
            return ObservationContext {
                trace_id: 0,
                root,
                semantic,
                duration_sampled: false,
            };
        };
        if let Some(arena) = inner.arena.as_ref() {
            arena.set_trace_sequence(slot, sequence);
        }
        ObservationContext {
            trace_id,
            root,
            semantic,
            duration_sampled: deterministic_sample(
                inner.run_hash,
                inner.exec_incarnation,
                trace_id,
                inner.sample_shift,
            ),
        }
    }

    pub fn scope(&self, context: ObservationContext, key: ObservationKey) -> ObservationScope {
        let Some(inner) = self.enabled_inner() else {
            return ObservationScope::off(context, key);
        };
        // Startup scopes are outside the workload hot path and occur only a
        // bounded number of times.  The compact startup bank has no separate
        // duration-sample field, so every recorded startup call must carry a
        // real duration rather than an unsampled zero.
        let start_ns = if context.duration_sampled || key.component == ComponentId::StartupRecovery
        {
            monotonic_ns().ok()
        } else {
            None
        };
        if let Some(arena) = inner.arena.as_ref() {
            arena.increment_active_scopes();
        }
        if inner.effective_mode == ObservationMode::Sampled && context.duration_sampled {
            if let (Some(slot), Some(timestamp_ns)) = (inner.producer_slot(), start_ns) {
                inner.write_event(
                    slot,
                    ObservationEvent {
                        timestamp_ns,
                        trace_id: context.trace_id,
                        component: key.component as u16,
                        stage: key.stage as u16,
                        root: context.root as u16,
                        semantic: context.semantic as u16,
                        kind: key.kind as u8,
                        result: ObservationResult::Success as u8,
                        flags: 1,
                        ..ObservationEvent::default()
                    },
                );
            }
        }
        ObservationScope {
            inner: Some(Arc::clone(inner)),
            context,
            key,
            start_ns,
            finished: false,
        }
    }

    pub fn record(
        &self,
        mut context: ObservationContext,
        key: ObservationKey,
        result: ObservationResult,
        value0: u64,
        value1: u64,
    ) {
        let Some(inner) = self.enabled_inner() else {
            return;
        };
        let Some(slot) = inner.producer_slot() else {
            return;
        };
        let sampled = context.duration_sampled;
        context.duration_sampled = false;
        inner.update_metric(slot, context, key, result, 0, value0, value1);
        if inner.effective_mode == ObservationMode::Sampled && sampled {
            inner.write_event(
                slot,
                ObservationEvent {
                    timestamp_ns: monotonic_ns().unwrap_or(0),
                    trace_id: context.trace_id,
                    value0,
                    value1,
                    component: key.component as u16,
                    stage: key.stage as u16,
                    root: context.root as u16,
                    semantic: context.semantic as u16,
                    kind: key.kind as u8,
                    result: result as u8,
                    ..ObservationEvent::default()
                },
            );
        }
    }

    pub fn record_duration(
        &self,
        context: ObservationContext,
        key: ObservationKey,
        result: ObservationResult,
        duration_ns: u64,
        objects: u64,
        bytes: u64,
    ) {
        let Some(inner) = self.enabled_inner() else {
            return;
        };
        let Some(slot) = inner.producer_slot() else {
            return;
        };
        inner.update_metric(slot, context, key, result, duration_ns, objects, bytes);
    }

    pub fn record_request(
        &self,
        context: ObservationContext,
        identity: RequestIdentity,
        edge: RequestEdge,
    ) {
        let Some(inner) = self.enabled_inner() else {
            return;
        };
        let hashes = request_hashes(identity);
        if let Some(arena) = inner.arena.as_ref() {
            arena.update_request_digest(edge, hashes);
            match edge {
                RequestEdge::Submit => arena.increment_active_requests(),
                RequestEdge::Consume => arena.decrement_active_requests(),
                RequestEdge::Observe | RequestEdge::Publish => {}
            }
        }
        if inner.effective_mode != ObservationMode::Sampled || !context.duration_sampled {
            return;
        }
        let Some(slot) = inner.producer_slot() else {
            return;
        };
        let (component, stage) = match edge {
            RequestEdge::Submit => (ComponentId::CxlClientTransport, StageId::SqPublish),
            RequestEdge::Observe => (ComponentId::AuthorityProgress, StageId::Admission),
            RequestEdge::Publish => (ComponentId::AuthorityProgress, StageId::CqePublish),
            RequestEdge::Consume => (ComponentId::CxlClientTransport, StageId::Decode),
        };
        inner.write_event(
            slot,
            ObservationEvent {
                timestamp_ns: monotonic_ns().unwrap_or(0),
                trace_id: context.trace_id,
                request_id: identity.request_id,
                op_id: identity.op_id,
                value0: hashes[0],
                value1: hashes[1],
                component: component as u16,
                stage: stage as u16,
                root: context.root as u16,
                semantic: context.semantic as u16,
                kind: ObservationKind::RequestLink as u8,
                result: ObservationResult::Success as u8,
                flags: edge as u16,
                ..ObservationEvent::default()
            },
        );
    }

    /// Re-select duration sampling from the compound serving identity. Client
    /// and authority observers share the run hash, so correlated request
    /// parent intervals use the same sample set without carrying trace fields
    /// in the SQE/CQE ABI.
    pub fn bind_request_context(
        &self,
        mut context: ObservationContext,
        identity: RequestIdentity,
    ) -> ObservationContext {
        let Some(inner) = self.enabled_inner() else {
            context.duration_sampled = false;
            return context;
        };
        let hashes = request_hashes(identity);
        let mixed = mix64(inner.run_hash ^ mix64(hashes[0]) ^ hashes[1].rotate_left(23));
        context.duration_sampled =
            inner.sample_shift == 0 || mixed & ((1u64 << inner.sample_shift) - 1) == 0;
        context
    }

    pub fn status(&self) -> ObservationStatus {
        let Some(inner) = self.inner.as_ref() else {
            return ObservationStatus::off();
        };
        inner.status()
    }

    pub fn arena_path(&self) -> Option<PathBuf> {
        self.inner
            .as_ref()
            .and_then(|inner| inner.arena.as_ref())
            .map(|arena| arena.path().to_owned())
    }

    pub fn effective_mode(&self) -> ObservationMode {
        self.enabled_inner()
            .map_or(ObservationMode::Off, |inner| inner.effective_mode)
    }

    /// Diagnostic and preflight lanes use the serving protocol too, but they
    /// must not contaminate workload component banks.
    pub fn for_workload_endpoint(&self, endpoint_id: u32) -> Self {
        let Some(inner) = self.enabled_inner() else {
            return Self::off();
        };
        if endpoint_id < 64 && inner.workload_endpoint_mask & (1u64 << endpoint_id) != 0 {
            self.clone()
        } else {
            Self::off()
        }
    }

    fn enabled_inner(&self) -> Option<&Arc<ObserverInner>> {
        self.inner
            .as_ref()
            .filter(|inner| inner.effective_mode != ObservationMode::Off)
    }
}

impl ObservationScope {
    fn off(context: ObservationContext, key: ObservationKey) -> Self {
        Self {
            inner: None,
            context,
            key,
            start_ns: None,
            finished: false,
        }
    }

    pub fn finish(mut self, result: ObservationResult, objects: u64, bytes: u64) -> u64 {
        let duration_ns = self
            .start_ns
            .and_then(|start| monotonic_ns().ok().map(|end| end.saturating_sub(start)))
            .unwrap_or(0);
        self.finished = true;
        if let Some(inner) = self.inner.as_ref() {
            if let Some(slot) = inner.producer_slot() {
                inner.update_metric(
                    slot,
                    self.context,
                    self.key,
                    result,
                    duration_ns,
                    objects,
                    bytes,
                );
                if inner.effective_mode == ObservationMode::Sampled && self.context.duration_sampled
                {
                    inner.write_event(
                        slot,
                        ObservationEvent {
                            timestamp_ns: self
                                .start_ns
                                .map(|start| start.saturating_add(duration_ns))
                                .unwrap_or(0),
                            trace_id: self.context.trace_id,
                            value0: objects,
                            value1: bytes,
                            component: self.key.component as u16,
                            stage: self.key.stage as u16,
                            root: self.context.root as u16,
                            semantic: self.context.semantic as u16,
                            kind: self.key.kind as u8,
                            result: result as u8,
                            flags: 2,
                            ..ObservationEvent::default()
                        },
                    );
                }
            }
            if let Some(arena) = inner.arena.as_ref() {
                arena.decrement_active_scopes();
            }
        }
        duration_ns
    }
}

impl Drop for ObservationScope {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Some(inner) = self.inner.as_ref() {
            if let Some(arena) = inner.arena.as_ref() {
                arena.increment_abandoned_scopes();
                arena.decrement_active_scopes();
            }
        }
    }
}

impl ObserverInner {
    fn invalid(
        requested_mode: ObservationMode,
        sample_shift: u8,
        producer_slots: u16,
        error: String,
    ) -> Self {
        Self {
            id: NEXT_OBSERVER_ID.fetch_add(1, Ordering::Relaxed),
            requested_mode,
            effective_mode: ObservationMode::Off,
            sample_shift,
            producer_slots,
            next_producer: AtomicU16::new(0),
            trace_sequences: std::array::from_fn(|_| AtomicU64::new(0)),
            run_hash: 0,
            exec_incarnation: 0,
            workload_endpoint_mask: 0,
            arena: None,
            arena_bytes: 0,
            arena_open_count: 0,
            clock_p50_ns: 0,
            clock_p99_ns: 0,
            clock_reads: 0,
            initialization_error: Some(error.into_boxed_str()),
        }
    }

    fn producer_slot(&self) -> Option<u16> {
        let last = LAST_PRODUCER.with(Cell::get);
        if last.observer_id == self.id {
            return (last.slot != TLS_OVERFLOW_SLOT).then_some(last.slot);
        }
        let existing = PRODUCER_REGISTRY.with(|registry| {
            registry
                .get()
                .iter()
                .copied()
                .find(|entry| entry.observer_id == self.id)
        });
        if let Some(entry) = existing {
            LAST_PRODUCER.with(|last| last.set(entry));
            return (entry.slot != TLS_OVERFLOW_SLOT).then_some(entry.slot);
        }

        let claimed = self
            .next_producer
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                current.checked_add(1)
            })
            .unwrap_or(u16::MAX);
        let entry = if claimed < self.producer_slots {
            if let Some(arena) = self.arena.as_ref() {
                arena.mark_producer(claimed, thread_identity());
            }
            TlsProducer {
                observer_id: self.id,
                slot: claimed,
            }
        } else {
            if let Some(arena) = self.arena.as_ref() {
                arena.mark_producer_overflow();
            }
            TlsProducer {
                observer_id: self.id,
                slot: TLS_OVERFLOW_SLOT,
            }
        };
        let cached = PRODUCER_REGISTRY.with(|registry| {
            let mut entries = registry.get();
            if let Some(empty) = entries.iter_mut().find(|item| item.observer_id == 0) {
                *empty = entry;
                registry.set(entries);
                true
            } else {
                false
            }
        });
        if !cached {
            self.mark_invalid(FLAG_INVALID);
            return None;
        }
        LAST_PRODUCER.with(|last| last.set(entry));
        (entry.slot != TLS_OVERFLOW_SLOT).then_some(entry.slot)
    }

    fn update_metric(
        &self,
        slot: u16,
        context: ObservationContext,
        key: ObservationKey,
        result: ObservationResult,
        duration_ns: u64,
        objects: u64,
        bytes: u64,
    ) {
        if let Some(arena) = self.arena.as_ref() {
            arena.update_metric(slot, context, key, result, duration_ns, objects, bytes);
        }
    }

    fn write_event(&self, slot: u16, event: ObservationEvent) {
        if let Some(arena) = self.arena.as_ref() {
            arena.write_event(slot, &event);
        }
    }

    fn mark_invalid(&self, flag: u64) {
        if let Some(arena) = self.arena.as_ref() {
            arena.mark_invalid(flag);
        }
    }

    fn status(&self) -> ObservationStatus {
        let arena = self.arena.as_ref();
        let flags = arena.map(MappedArena::flags).unwrap_or(FLAG_INVALID);
        let initialization_error = self.initialization_error.as_deref().map(str::to_owned);
        let valid = initialization_error.is_none()
            && ((self.effective_mode == ObservationMode::Off
                && self.requested_mode == ObservationMode::Off)
                || (self.effective_mode != ObservationMode::Off && flags & FLAG_INVALID == 0));
        let validity_reason = if initialization_error.is_some() {
            "initialization_failed"
        } else if flags & FLAG_INVALID != 0 {
            "runtime_invalid"
        } else if self.effective_mode == ObservationMode::Off {
            "observation_off"
        } else {
            "valid"
        };
        let path = arena.map(|arena| arena.path().to_owned());
        let filename = path
            .as_ref()
            .and_then(|path| path.file_name())
            .map(|value| value.to_string_lossy().into_owned());
        ObservationStatus {
            requested_mode: self.requested_mode,
            effective_mode: self.effective_mode,
            schema_major: SCHEMA_MAJOR,
            schema_minor: SCHEMA_MINOR,
            clock_backend: if self.effective_mode == ObservationMode::Off {
                "none".to_owned()
            } else {
                "clock_gettime_monotonic".to_owned()
            },
            clock_p50_ns: self.clock_p50_ns,
            clock_p99_ns: self.clock_p99_ns,
            clock_reads: self.clock_reads,
            arena_path: path,
            arena_filename: filename,
            arena_bytes: self.arena_bytes,
            arena_open_count: self.arena_open_count,
            producer_slots: self.producer_slots,
            producer_slots_claimed: arena
                .map(|arena| arena.counter(HEADER_PRODUCER_CLAIMED_OFFSET))
                .unwrap_or(0),
            producer_overflow: arena
                .map(|arena| arena.counter(HEADER_PRODUCER_OVERFLOW_OFFSET))
                .unwrap_or(0),
            identity_overflow: arena
                .map(|arena| arena.counter(HEADER_IDENTITY_OVERFLOW_OFFSET))
                .unwrap_or(0),
            event_count: arena
                .map(|arena| arena.counter(HEADER_EVENT_COUNT_OFFSET))
                .unwrap_or(0),
            event_overflow: arena
                .map(|arena| arena.counter(HEADER_EVENT_OVERFLOW_OFFSET))
                .unwrap_or(0),
            histogram_saturation: arena
                .map(|arena| arena.counter(HEADER_HISTOGRAM_SATURATION_OFFSET))
                .unwrap_or(0),
            active_scopes: arena
                .map(|arena| arena.counter(HEADER_ACTIVE_SCOPES_OFFSET))
                .unwrap_or(0),
            active_requests: arena
                .map(|arena| arena.counter(HEADER_ACTIVE_REQUESTS_OFFSET))
                .unwrap_or(0),
            pending_persistence: arena
                .map(|arena| arena.counter(HEADER_PENDING_PERSISTENCE_OFFSET))
                .unwrap_or(0),
            abandoned_scopes: arena
                .map(|arena| arena.counter(HEADER_ABANDONED_SCOPES_OFFSET))
                .unwrap_or(0),
            valid,
            initialization_error,
            export_error: None,
            validity_reason: validity_reason.to_owned(),
        }
    }
}

fn initialize_inner(config: &ObservationConfig) -> Result<ObserverInner, String> {
    if config.sample_shift > 20 {
        return Err("sample_shift must be in 0..=20".to_owned());
    }
    if !(8 * 1024 * 1024..=64 * 1024 * 1024).contains(&config.arena_bytes) {
        return Err("arena_bytes must be in 8..=64 MiB".to_owned());
    }
    if config.producer_slots == 0 || config.producer_slots > 8 {
        return Err("producer_slots must be in 1..=8".to_owned());
    }
    let run_hash = hash_bytes(config.run_id.as_bytes(), 0x32bd_89a9_4f0c_d619);
    let (clock_p50_ns, clock_p99_ns, calibration_reads) = calibrate_clock()?;
    let realtime_before = realtime_ns()?;
    let monotonic_anchor = monotonic_ns()?;
    let realtime_after = realtime_ns()?;
    let realtime_anchor =
        realtime_before.saturating_add(realtime_after.saturating_sub(realtime_before) / 2);
    let anchor_span_ns = realtime_after.saturating_sub(realtime_before);
    let clock_reads = calibration_reads.saturating_add(3);
    let arena = MappedArena::create(ArenaCreateConfig {
        mode: config.mode,
        sample_shift: config.sample_shift,
        arena_bytes: config.arena_bytes,
        producer_slots: config.producer_slots,
        run_id: &config.run_id,
        directory: &config.directory,
        identity: &config.identity,
        workload_endpoint_mask: config.workload_endpoint_mask,
        run_hash,
        realtime_ns: realtime_anchor,
        monotonic_ns: monotonic_anchor,
        anchor_span_ns,
        clock_p50_ns,
        clock_p99_ns,
        clock_reads,
    })
    .map_err(|error| error.to_string())?;
    Ok(ObserverInner {
        id: NEXT_OBSERVER_ID.fetch_add(1, Ordering::Relaxed),
        requested_mode: config.mode,
        effective_mode: config.mode,
        sample_shift: config.sample_shift,
        producer_slots: config.producer_slots,
        next_producer: AtomicU16::new(0),
        trace_sequences: std::array::from_fn(|_| AtomicU64::new(0)),
        run_hash,
        exec_incarnation: config.identity.exec_incarnation,
        workload_endpoint_mask: config.workload_endpoint_mask,
        arena: Some(arena),
        arena_bytes: config.arena_bytes,
        arena_open_count: 1,
        clock_p50_ns,
        clock_p99_ns,
        clock_reads,
        initialization_error: None,
    })
}

pub fn trace_id_from_parts(producer_slot: u16, local_sequence: u64) -> Option<u64> {
    if local_sequence == 0 || local_sequence > TRACE_SEQUENCE_MASK {
        return None;
    }
    Some((u64::from(producer_slot) << 48) | local_sequence)
}

fn next_trace_sequence(counter: &AtomicU64) -> Option<u64> {
    counter
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            (current < TRACE_SEQUENCE_MASK).then_some(current + 1)
        })
        .ok()
        .map(|previous| previous + 1)
}

pub fn deterministic_sample(
    run_hash: u64,
    process_incarnation: u64,
    trace_id: u64,
    shift: u8,
) -> bool {
    if shift >= 64 {
        return false;
    }
    if shift == 0 {
        return true;
    }
    let mixed = mix64(run_hash ^ mix64(process_incarnation) ^ mix64(trace_id));
    mixed & ((1u64 << shift) - 1) == 0
}

fn request_hashes(identity: RequestIdentity) -> [u64; 2] {
    let values = [
        (u64::from(identity.peer_process_id) << 32) | u64::from(identity.authority_id),
        u64::from(identity.lane_id),
        identity.peer_exec_incarnation,
        identity.session_generation,
        identity.lane_generation,
        identity.request_id,
        identity.op_id,
    ];
    let mut first: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut second: u64 = 0xd6e8_feb8_6659_fd93;
    for value in values {
        first = mix64(first ^ value);
        second = mix64(second.wrapping_add(value.rotate_left(17)));
    }
    [first, second]
}

fn hash_bytes(bytes: &[u8], seed: u64) -> u64 {
    let mut value = seed;
    for byte in bytes {
        value ^= u64::from(*byte);
        value = value.wrapping_mul(0x100_0000_01b3);
    }
    mix64(value)
}

fn mix64(mut value: u64) -> u64 {
    value ^= value >> 30;
    value = value.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value ^= value >> 27;
    value = value.wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn calibrate_clock() -> Result<(u64, u64, u64), String> {
    let mut samples = Vec::with_capacity(CLOCK_CALIBRATION_SAMPLES);
    for _ in 0..CLOCK_CALIBRATION_SAMPLES {
        let before = monotonic_ns()?;
        let after = monotonic_ns()?;
        samples.push(after.saturating_sub(before));
    }
    samples.sort_unstable();
    let p50 = samples[samples.len() / 2];
    let p99 = samples[(samples.len() * 99 / 100).min(samples.len() - 1)];
    Ok((p50, p99, (CLOCK_CALIBRATION_SAMPLES * 2) as u64))
}

fn monotonic_ns() -> Result<u64, String> {
    clock_ns(libc::CLOCK_MONOTONIC)
}

fn realtime_ns() -> Result<u64, String> {
    clock_ns(libc::CLOCK_REALTIME)
}

fn clock_ns(clock: libc::clockid_t) -> Result<u64, String> {
    let mut time: libc::timespec = unsafe { std::mem::zeroed() };
    if unsafe { libc::clock_gettime(clock, &mut time) } != 0 {
        return Err(std::io::Error::last_os_error().to_string());
    }
    let seconds = u64::try_from(time.tv_sec).map_err(|_| "negative clock seconds".to_owned())?;
    let nanos = u64::try_from(time.tv_nsec).map_err(|_| "negative clock nanos".to_owned())?;
    Ok(seconds.saturating_mul(1_000_000_000).saturating_add(nanos))
}

fn parse_env<T>(name: &str) -> Option<T>
where
    T: std::str::FromStr,
{
    crate::env_compat::var(name).ok()?.parse().ok()
}

fn endpoint_mask(value: &str) -> Option<u64> {
    let mut mask = 0u64;
    if value.is_empty() {
        return Some(mask);
    }
    for item in value.split(',') {
        let endpoint: u32 = item.parse().ok()?;
        if endpoint >= 64 {
            return None;
        }
        mask |= 1u64 << endpoint;
    }
    Some(mask)
}

fn thread_identity() -> u64 {
    unsafe { libc::pthread_self() as usize as u64 }
}

#[cfg(test)]
mod tests {
    use super::{next_trace_sequence, AtomicU64, Ordering, TRACE_SEQUENCE_MASK};

    #[test]
    fn trace_sequence_exhaustion_never_wraps_or_reuses_an_identity() {
        let counter = AtomicU64::new(TRACE_SEQUENCE_MASK - 1);
        assert_eq!(next_trace_sequence(&counter), Some(TRACE_SEQUENCE_MASK));
        assert_eq!(next_trace_sequence(&counter), None);
        assert_eq!(next_trace_sequence(&counter), None);
        assert_eq!(counter.load(Ordering::Relaxed), TRACE_SEQUENCE_MASK);
    }
}
