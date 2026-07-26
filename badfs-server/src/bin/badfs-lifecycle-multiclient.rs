use badfs_common::error::Error as BadfsError;
use badfs_common::fabric::{
    fabric_checksum, FabricCapabilities, FabricEndpoint, FabricKind, FabricRegionId,
    FABRIC_PROTOCOL_VERSION,
};
use badfs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use badfs_common::lifecycle::{
    LifecycleAudit, LifecycleFailpoint, LifecycleFailpointSpec, LifecycleFileInfo, LifecycleLease,
    LifecycleOperationResult, LifecycleOperationStatus, LifecycleReadResult,
    LifecycleReserveRequest, LifecycleWritePrecondition, LogicalRange,
};
use badfs_common::rpc::{BadfsService, BadfsServiceClient};
use badfs_server::{BackendKind, BadfsServer, CxlPersistMode, ServerConfig};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt::Write as _;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use tarpc::context;
use tarpc::server::{self, Channel};
use tokio_serde::formats::Bincode;

type AppResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

const OWNER_A: u64 = 10_001;
const OWNER_B: u64 = 20_002;
const VISIBILITY_FILE_ID: u64 = 103;
const POOL_SIZE: u64 = 32 * 1024 * 1024;
const MAX_EXTENTS: usize = 24;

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

struct HistoryClient {
    process: u64,
    owner: u64,
    rpc: BadfsServiceClient,
    region_id: FabricRegionId,
    pool_path: PathBuf,
}

impl HistoryClient {
    async fn connect(
        address: SocketAddr,
        process: u64,
        owner: u64,
        region_id: FabricRegionId,
        pool_path: PathBuf,
    ) -> AppResult<Self> {
        let stream = tokio::net::TcpStream::connect(address).await?;
        let transport = tarpc::serde_transport::Transport::from((stream, Bincode::default()));
        let rpc = BadfsServiceClient::new(tarpc::client::Config::default(), transport).spawn();
        let endpoint = FabricEndpoint {
            protocol_version: FABRIC_PROTOCOL_VERSION,
            owner,
            kind: FabricKind::Cxl,
            supported_region_ids: vec![region_id],
            capabilities: FabricCapabilities::RPC_BLOB
                | FabricCapabilities::LIFECYCLE_BLOB
                | FabricCapabilities::SHARED_REGION
                | FabricCapabilities::LIFECYCLE_DIRECT_FINAL,
        };
        let session = rpc.connect_fabric(context::current(), endpoint).await?;
        require(
            session.client_owner == owner
                && session.selected_region == Some(region_id)
                && session
                    .capabilities
                    .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL),
            "lifecycle direct capability was not negotiated",
        )?;
        Ok(Self {
            process,
            owner,
            rpc,
            region_id,
            pool_path,
        })
    }

    async fn ensure_file(&self, file_id: u64, name: &str) -> AppResult<()> {
        self.rpc
            .lifecycle_ensure_file(context::current(), file_id, name.to_owned())
            .await??;
        Ok(())
    }

    async fn file_info(&self, file_id: u64) -> AppResult<LifecycleFileInfo> {
        Ok(self
            .rpc
            .lifecycle_file_info(context::current(), file_id)
            .await??)
    }

    async fn audit(&self) -> AppResult<LifecycleAudit> {
        Ok(self.rpc.lifecycle_audit(context::current()).await??)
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
                context::current(),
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
        let prepared = self
            .rpc
            .lifecycle_prepare(context::current(), lease, None)
            .await??;
        require_status(&prepared, LifecycleOperationStatus::Pending, "prepare")?;
        let grant = self
            .rpc
            .lifecycle_direct_grant(context::current(), lease)
            .await??;
        require(
            grant.lease == lease
                && grant.region_id == self.region_id
                && grant.data_length == range.length,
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
            .lifecycle_store_direct(context::current(), lease, 0, range.length, checksum, None)
            .await??;
        require_status(&stored, LifecycleOperationStatus::Pending, "direct store")?;
        Ok(Candidate { lease, checksum })
    }

    async fn persist_commit(&self, candidate: Candidate) -> AppResult<()> {
        let persisted = self
            .rpc
            .lifecycle_persist(context::current(), candidate.lease, None)
            .await??;
        require_status(&persisted, LifecycleOperationStatus::Pending, "persist")?;
        let committed = self
            .rpc
            .lifecycle_commit(
                context::current(),
                candidate.lease,
                candidate.checksum,
                None,
            )
            .await??;
        require_status(&committed, LifecycleOperationStatus::Pending, "commit")
    }

    async fn publish(&self, candidate: Candidate) -> AppResult<LifecycleOperationResult> {
        let published = self
            .rpc
            .lifecycle_publish(context::current(), candidate.lease, None)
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
        match self
            .rpc
            .lifecycle_read(context::current(), file_id, range)
            .await?
        {
            Ok(result) => Ok(Some(result)),
            Err(BadfsError::NotFound) => Ok(None),
            Err(error) => Err(Box::new(error)),
        }
    }

    async fn rename(&self, file_id: u64, name: &str) -> AppResult<()> {
        self.rpc
            .lifecycle_rename(context::current(), file_id, name.to_owned())
            .await??;
        Ok(())
    }

    async fn truncate(&self, file_id: u64, range: LogicalRange) -> AppResult<()> {
        self.rpc
            .lifecycle_truncate(context::current(), file_id, range)
            .await??;
        Ok(())
    }

    async fn unlink(&self, file_id: u64) -> AppResult<()> {
        self.rpc
            .lifecycle_unlink(context::current(), file_id)
            .await??;
        Ok(())
    }

    async fn persist_terminal(&self, candidate: Candidate) -> AppResult<LifecycleOperationResult> {
        Ok(self
            .rpc
            .lifecycle_persist(context::current(), candidate.lease, None)
            .await??)
    }

    async fn publish_with_lost_reply(&self, candidate: Candidate) -> AppResult<()> {
        self.persist_commit(candidate).await?;
        let response = self
            .rpc
            .lifecycle_publish(
                context::current(),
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
            .lifecycle_status(context::current(), candidate.lease.op_id)
            .await??;
        require_status(
            &status,
            LifecycleOperationStatus::Success,
            "same-operation status replay",
        )
    }

    async fn release(&self) {
        let _ = self.rpc.release_owner(context::current(), self.owner).await;
    }
}

#[derive(Serialize)]
struct CaseSummary {
    name: String,
    positive_history: String,
    negative_history: String,
    negative_mutation: String,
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
    history.invoke(a.process, first_mops.clone());
    let first_candidate = a
        .begin_direct(ids.take(), file_id, first, epoch, b"d111")
        .await?;
    history.invoke(b.process, second_mops.clone());
    let second_candidate = b
        .begin_direct(ids.take(), file_id, second, epoch, b"e222")
        .await?;
    b.finish_direct(second_candidate).await?;
    history.ok(b.process, second_mops);
    a.finish_direct(first_candidate).await?;
    history.ok(a.process, first_mops);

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
    let winner_mops = vec![Mop::write("overlap-r0", Atom::text("o111"))];
    let rejected_mops = vec![Mop::write("overlap-r0", Atom::text("o222"))];
    history.invoke(a.process, winner_mops.clone());
    let winner = a
        .begin_direct(ids.take(), file_id, range, epoch, b"o111")
        .await?;
    history.invoke(b.process, rejected_mops.clone());
    let rejected = b.reserve(ids.take(), file_id, range, epoch).await?;
    require_status(
        &rejected,
        LifecycleOperationStatus::Conflict,
        "overlapping reserve",
    )?;
    history.fail(b.process, rejected_mops);
    a.finish_direct(winner).await?;
    history.ok(a.process, winner_mops);
    let observed = b.read(file_id, range).await?;
    require_data(observed, b"o111")?;
    record_read(&mut history, b.process, "overlap-r0", Atom::text("o111"));

    let mut negative = history.clone();
    negative.replace_last_ok_read("overlap-r0", Atom::text("o222"))?;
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

fn inspect_trace(path: &Path, lost_op_id: u64) -> AppResult<(Vec<u64>, usize, usize)> {
    let contents = std::fs::read_to_string(path)?;
    let mut direct_grant_owners = BTreeSet::new();
    let mut direct_store_owners = BTreeSet::new();
    let mut grant_owners = BTreeMap::<(u64, u64), u64>::new();
    let mut direct_grants = 0;
    let mut direct_stores = 0;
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
    for required in ["read", "rename", "truncate", "unlink"] {
        require(
            events.contains(required),
            format!("trace is missing {required}"),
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
    let old_read_before_publish = visibility_events.iter().any(|(sequence, event, op_id)| {
        event == "read"
            && *op_id != visibility_op_id
            && visibility_commit < *sequence
            && *sequence < visibility_publish
    });
    let new_read_after_publish = visibility_events.iter().any(|(sequence, event, op_id)| {
        event == "read" && *op_id == visibility_op_id && visibility_publish < *sequence
    });
    require(
        old_read_before_publish && new_read_after_publish,
        "visibility trace did not bracket publication with old/new reads",
    )?;
    Ok((
        direct_grant_owners.into_iter().collect(),
        direct_grants,
        direct_stores,
    ))
}

fn server_config(
    root: &Path,
    pool_path: &Path,
    trace_path: &Path,
    region_id: FabricRegionId,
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
        trusted_direct_final: false,
        lifecycle_blob: true,
        lifecycle_direct_final: true,
        lifecycle_direct_read: false,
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
        tokio::spawn(channel.execute(connection.serve()));
    }
}

struct RunOptions {
    output: PathBuf,
    server_from_env: bool,
}

fn parse_options() -> AppResult<RunOptions> {
    let mut args = std::env::args_os().skip(1);
    let flag = args.next().ok_or_else(|| {
        other_error("usage: badfs-lifecycle-multiclient --output-dir PATH [--server-from-env]")
    })?;
    let path = args
        .next()
        .ok_or_else(|| other_error("missing --output-dir value"))?;
    require(flag == "--output-dir", "expected --output-dir")?;
    let server_from_env = match args.next() {
        Some(value) => {
            require(value == "--server-from-env", "unexpected extra argument")?;
            true
        }
        None => false,
    };
    require(args.next().is_none(), "unexpected extra arguments")?;
    Ok(RunOptions {
        output: PathBuf::from(path),
        server_from_env,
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

#[tokio::main]
async fn main() -> AppResult<()> {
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
            server_config(&server_root, &pool_path, &trace_path, region_id),
            pool_path,
            region_id,
            POOL_SIZE,
            MAX_EXTENTS,
        )
    };
    let handler = BadfsServer::new(&config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server_task = tokio::spawn(serve(listener, handler));

    let a = HistoryClient::connect(address, 0, OWNER_A, region_id, pool_path.clone()).await?;
    let b = HistoryClient::connect(address, 1, OWNER_B, region_id, pool_path.clone()).await?;
    let mut ids = OperationIds::new();
    let mut cases = Vec::new();
    disjoint_case(&output, &mut cases, &a, &b, &mut ids).await?;
    overlap_case(&output, &mut cases, &a, &b, &mut ids).await?;
    visibility_case(&output, &mut cases, &a, &b, &mut ids).await?;
    rename_case(&output, &mut cases, &a, &b, &mut ids).await?;
    truncate_case(&output, &mut cases, &a, &b, &mut ids).await?;
    unlink_case(&output, &mut cases, &a, &b, &mut ids).await?;
    let lost_op_id = ids.next + 1;
    lost_reply_case(&output, &mut cases, &a, &b, &mut ids).await?;

    let final_audit = a.audit().await?;
    let (direct_owners, direct_grants, direct_stores) = inspect_trace(&trace_path, lost_op_id)?;
    require(
        cases.len() == 7,
        "history generator did not produce seven cases",
    )?;
    require(
        final_audit.pending_operations == 0
            && final_audit.reusable_extents == 0
            && final_audit.backend_live_extents <= max_extents,
        "final lifecycle audit crossed the bounded no-reuse envelope",
    )?;
    let owners = BTreeMap::from([(a.process, a.owner), (b.process, b.owner)]);
    let summary = GeneratorSummary {
        schema_version: "badfs.lifecycle.multiclient-history.v1",
        verdict: "accepted",
        owners,
        region_id: region_id.to_string(),
        pool_size,
        max_extents,
        cases,
        direct_owners,
        direct_grants,
        direct_stores,
        final_audit,
    };
    std::fs::write(
        output.join("generator-summary.json"),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    std::fs::write(
        output.join("claim-boundary.txt"),
        "BOUNDED_ONE_SERVER_TWO_CLIENT_SOFTWARE_DIRECT_CANDIDATES\n\
         No physical CXL/DAX persistence, hardware revoke, cross-owner extent reuse, \
         default POSIX cutover, cross-server transaction, IO500, or performance claim.\n",
    )?;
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
            "output": output,
        }))?
    );
    Ok(())
}
