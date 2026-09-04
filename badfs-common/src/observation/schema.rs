use serde::{Deserialize, Serialize};
use std::convert::TryInto;

pub const ARENA_MAGIC: &[u8; 8] = b"LEGOFSO1";
pub const SCHEMA_MAJOR: u16 = 1;
pub const SCHEMA_MINOR: u16 = 2;
pub const EVENT_RECORD_BYTES: usize = 64;
pub const METRIC_SLOTS: usize = 384;
pub const DEFAULT_PRODUCER_SLOTS: u16 = 8;

#[repr(u16)]
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum ComponentId {
    SyscallIntercept = 1,
    ClientSemantics = 2,
    DirectMetadataRead = 3,
    CxlClientTransport = 4,
    AuthorityProgress = 5,
    DispatcherCodec = 6,
    NamespaceMetadata = 7,
    LifecycleTransaction = 8,
    DataArenaExtent = 9,
    Persistence = 10,
    StartupRecovery = 11,
}

impl ComponentId {
    pub const COUNT: usize = 11;
}

#[repr(u16)]
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum RootSyscallFamily {
    Create = 1,
    Mkdir = 2,
    Stat = 3,
    Unlink = 4,
    Rmdir = 5,
    Readdir = 6,
    Open = 7,
    Close = 8,
    Read = 9,
    Write = 10,
    Fsync = 11,
    Sync = 12,
    Rename = 13,
    Other = 14,
}

impl RootSyscallFamily {
    pub const COUNT: usize = 14;
}

#[repr(u16)]
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum SemanticOperationFamily {
    Create = 1,
    Mkdir = 2,
    Stat = 3,
    Unlink = 4,
    Rmdir = 5,
    Readdir = 6,
    Open = 7,
    Close = 8,
    Read = 9,
    Write = 10,
    Fsync = 11,
    Sync = 12,
    Rename = 13,
    Other = 14,
}

impl SemanticOperationFamily {
    pub const COUNT: usize = 14;
}

impl From<RootSyscallFamily> for SemanticOperationFamily {
    fn from(root: RootSyscallFamily) -> Self {
        match root {
            RootSyscallFamily::Create => Self::Create,
            RootSyscallFamily::Mkdir => Self::Mkdir,
            RootSyscallFamily::Stat => Self::Stat,
            RootSyscallFamily::Unlink => Self::Unlink,
            RootSyscallFamily::Rmdir => Self::Rmdir,
            RootSyscallFamily::Readdir => Self::Readdir,
            RootSyscallFamily::Open => Self::Open,
            RootSyscallFamily::Close => Self::Close,
            RootSyscallFamily::Read => Self::Read,
            RootSyscallFamily::Write => Self::Write,
            RootSyscallFamily::Fsync => Self::Fsync,
            RootSyscallFamily::Sync => Self::Sync,
            RootSyscallFamily::Rename => Self::Rename,
            RootSyscallFamily::Other => Self::Other,
        }
    }
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum ObservationKind {
    Parent = 1,
    ExclusiveWork = 2,
    Wait = 3,
    Counter = 4,
    Transition = 5,
    RequestLink = 6,
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationMode {
    Off = 0,
    Aggregate = 1,
    Sampled = 2,
}

impl Default for ObservationMode {
    fn default() -> Self {
        Self::Off
    }
}

impl ObservationMode {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "off" => Some(Self::Off),
            "aggregate" => Some(Self::Aggregate),
            "sampled" => Some(Self::Sampled),
            _ => None,
        }
    }
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProcessRole {
    ClientRank = 1,
    Server = 2,
    DiagnosticClient = 3,
}

impl ProcessRole {
    pub fn filename_component(self) -> &'static str {
        match self {
            Self::ClientRank => "client-rank",
            Self::Server => "server",
            Self::DiagnosticClient => "diagnostic-client",
        }
    }
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum ObservationResult {
    Success = 0,
    Error = 1,
    Retry = 2,
    Dropped = 3,
    Cancelled = 4,
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum RequestEdge {
    Submit = 1,
    Observe = 2,
    Publish = 3,
    Consume = 4,
}

impl RequestEdge {
    pub(crate) fn index(self) -> usize {
        self as usize - 1
    }
}

#[repr(u16)]
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StageId {
    HookToClient = 1,
    ResultTranslate = 2,
    LocalValidation = 3,
    NamespaceResolution = 4,
    FdOfd = 5,
    LocalFinalization = 6,
    ReadAdmission = 7,
    RootLoad = 8,
    MarkerLoad = 9,
    PayloadRead = 10,
    Revalidate = 11,
    Encode = 12,
    CallGateWait = 13,
    SqCreditObserve = 14,
    SqPublish = 15,
    CqActivePoll = 16,
    CqSleep = 17,
    CqDetectionBound = 18,
    Decode = 19,
    LaneScan = 20,
    SqDetectionBound = 21,
    Admission = 22,
    SchedulerWait = 23,
    ActiveDispatch = 24,
    CqePublish = 25,
    DispatcherDecode = 26,
    DispatcherRoute = 27,
    DispatcherEncode = 28,
    MetadataLookup = 29,
    MetadataMutation = 30,
    MetadataLockWait = 31,
    MetadataLockHold = 32,
    MetadataRecordCopy = 33,
    LifecycleReserve = 34,
    LifecycleStage = 35,
    LifecycleCommit = 36,
    LifecyclePublish = 37,
    DependencyWait = 38,
    ArenaLockWait = 39,
    ArenaStateClone = 40,
    ArenaPlan = 41,
    ArenaBackendReserve = 42,
    ArenaStateBuild = 43,
    ArenaValidate = 44,
    ArenaInstall = 45,
    ArenaStatePersist = 46,
    PersistenceEnqueue = 47,
    PersistenceQueueWait = 48,
    PersistenceBatch = 49,
    PersistenceProvider = 50,
    PersistenceBarrier = 51,
    StartupBootstrap = 52,
    StartupMapping = 53,
    StartupAuthorityOpen = 54,
    StartupNamespaceRecovery = 55,
    StartupControlOpen = 56,
    StartupListenerReady = 57,
    StartupLaneProvision = 58,
    /// Full client interval from a successful SQ publication until the
    /// matching, validated CQE is consumed. Poll and sleep stages are nested
    /// diagnostics and must not be added to this parent interval.
    TransportRemoteWait = 59,
    /// Server-local parent interval from successful SQ observation to the
    /// successful publication of the matching CQE.
    AuthorityRequestService = 60,
    /// Waiting for the authority's completion-publication admission guard.
    CompletionPublicationWait = 61,
}

impl StageId {
    pub const COUNT: usize = 61;
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ObservationEvent {
    pub timestamp_ns: u64,
    pub trace_id: u64,
    pub request_id: u64,
    pub op_id: u64,
    pub value0: u64,
    pub value1: u64,
    pub identity_index: u32,
    pub component: u16,
    pub stage: u16,
    pub root: u16,
    pub semantic: u16,
    pub kind: u8,
    pub result: u8,
    pub flags: u16,
}

const _: () = assert!(std::mem::size_of::<ObservationEvent>() == EVENT_RECORD_BYTES);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventDecodeError {
    Truncated,
}

impl ObservationEvent {
    pub fn encode_le(&self) -> [u8; EVENT_RECORD_BYTES] {
        let mut bytes = [0u8; EVENT_RECORD_BYTES];
        bytes[0..8].copy_from_slice(&self.timestamp_ns.to_le_bytes());
        bytes[8..16].copy_from_slice(&self.trace_id.to_le_bytes());
        bytes[16..24].copy_from_slice(&self.request_id.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.op_id.to_le_bytes());
        bytes[32..40].copy_from_slice(&self.value0.to_le_bytes());
        bytes[40..48].copy_from_slice(&self.value1.to_le_bytes());
        bytes[48..52].copy_from_slice(&self.identity_index.to_le_bytes());
        bytes[52..54].copy_from_slice(&self.component.to_le_bytes());
        bytes[54..56].copy_from_slice(&self.stage.to_le_bytes());
        bytes[56..58].copy_from_slice(&self.root.to_le_bytes());
        bytes[58..60].copy_from_slice(&self.semantic.to_le_bytes());
        bytes[60] = self.kind;
        bytes[61] = self.result;
        bytes[62..64].copy_from_slice(&self.flags.to_le_bytes());
        bytes
    }

    pub fn decode_le(bytes: &[u8]) -> Result<Self, EventDecodeError> {
        if bytes.len() < EVENT_RECORD_BYTES {
            return Err(EventDecodeError::Truncated);
        }
        Ok(Self {
            timestamp_ns: u64::from_le_bytes(bytes[0..8].try_into().unwrap()),
            trace_id: u64::from_le_bytes(bytes[8..16].try_into().unwrap()),
            request_id: u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
            op_id: u64::from_le_bytes(bytes[24..32].try_into().unwrap()),
            value0: u64::from_le_bytes(bytes[32..40].try_into().unwrap()),
            value1: u64::from_le_bytes(bytes[40..48].try_into().unwrap()),
            identity_index: u32::from_le_bytes(bytes[48..52].try_into().unwrap()),
            component: u16::from_le_bytes(bytes[52..54].try_into().unwrap()),
            stage: u16::from_le_bytes(bytes[54..56].try_into().unwrap()),
            root: u16::from_le_bytes(bytes[56..58].try_into().unwrap()),
            semantic: u16::from_le_bytes(bytes[58..60].try_into().unwrap()),
            kind: bytes[60],
            result: bytes[61],
            flags: u16::from_le_bytes(bytes[62..64].try_into().unwrap()),
        })
    }
}

pub fn schema_is_compatible(major: u16, _minor: u16, record_bytes: u16) -> bool {
    major == SCHEMA_MAJOR && record_bytes as usize >= EVENT_RECORD_BYTES
}
