#[path = "file_transactions/directory_move.rs"]
mod directory_move;
#[path = "file_transactions/rename.rs"]
mod rename;
use legofs_common::{
    cred::Cred,
    fabric_mapping::{FabricMapAccess, FabricRegionMapping},
    namespace::{
        DirectoryBarrierIntent, DirectoryHandle, DirectoryView, FileLinkIntent, FileLinkKind,
        FileLinkName, NamespaceManifest,
    },
    serving_transport::{
        durable_journal::{CxlDurableJournal, DurableJournalReader},
        internal::{FileId, MarkerSegmentDescriptor, ParticipantPrepareReceipt, TxId},
        layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH},
    },
};
use legofs_server::authority_transaction::{AuthorityTransactionError, AuthorityTransactionStore};
use std::{collections::BTreeMap, fs::OpenOptions, path::PathBuf, sync::Arc};

const PARTITION: u64 = 128 * 1024 * 1024;
struct Cluster {
    path: PathBuf,
    manifest: NamespaceManifest,
    mappings: Vec<Arc<FabricRegionMapping>>,
    layouts: Vec<ServingRegionLayout>,
    readers: BTreeMap<u32, DurableJournalReader>,
    stores: Vec<Option<Arc<AuthorityTransactionStore>>>,
}
impl Cluster {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "legofs-file-transactions-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap()
            .set_len(4 * PARTITION)
            .unwrap();
        let mut result = Self {
            path,
            manifest: NamespaceManifest::new([21; 16], 3, &[0, 1, 2, 3]).unwrap(),
            mappings: vec![],
            layouts: vec![],
            readers: BTreeMap::new(),
            stores: (0..4).map(|_| None).collect(),
        };
        for id in 0..4 {
            let layout = ServingRegionLayout::new(
                id as u64 * PARTITION,
                PARTITION,
                4,
                DEFAULT_LANE_DEPTH,
                4096,
            )
            .unwrap();
            let mapping = Arc::new(
                FabricRegionMapping::open(
                    &result.path,
                    layout.region_offset,
                    layout.region_length,
                    FabricMapAccess::ReadWrite,
                )
                .unwrap(),
            );
            let journal = CxlDurableJournal::open(
                mapping.clone(),
                layout.txn_journal_offset,
                layout.txn_journal_length,
                id,
                3,
                1,
            )
            .unwrap();
            result.readers.insert(id, journal.reader());
            result.mappings.push(mapping);
            result.layouts.push(layout);
        }
        for id in 0..4 {
            result.stores[id] = Some(Arc::new(result.open(id).unwrap()));
        }
        result
    }
    fn open(&self, id: usize) -> Result<AuthorityTransactionStore, AuthorityTransactionError> {
        let layout = self.layouts[id];
        let journal = CxlDurableJournal::open(
            self.mappings[id].clone(),
            layout.txn_journal_offset,
            layout.txn_journal_length,
            id as u32,
            3,
            1,
        )
        .unwrap();
        AuthorityTransactionStore::open(
            id as u32,
            3,
            1,
            17,
            MarkerSegmentDescriptor {
                authority: id as u32,
                format_generation: 3,
                segment_generation: 1,
                region_offset: layout.marker_segment_offset,
                length: layout.marker_segment_length,
            },
            Some(self.mappings[id].clone()),
            journal,
            self.readers.clone(),
        )
    }
    fn store(&self, id: usize) -> &Arc<AuthorityTransactionStore> {
        self.stores[id].as_ref().unwrap()
    }
    fn reopen(&mut self, id: usize) {
        self.stores[id] = None;
        self.stores[id] = Some(Arc::new(self.open(id).unwrap()));
    }
    fn name(&self, owner: u32, prefix: &str) -> FileLinkName {
        FileLinkName {
            directory: DirectoryHandle::new(&self.manifest, self.manifest.root(), 1).unwrap(),
            name: (0..1000)
                .map(|n| format!("{prefix}-{n}").into_bytes())
                .find(|name| {
                    self.manifest
                        .route(self.manifest.root(), name)
                        .unwrap()
                        .authority
                        == owner
                })
                .unwrap(),
        }
    }
    fn intent(&self) -> FileLinkIntent {
        FileLinkIntent {
            format_version: 1,
            manifest: self.manifest.encode(),
            transaction: TxId {
                coordinator_authority: 3,
                coordinator_generation: 3,
                sequence: 7,
            },
            source: self.name(1, "source"),
            source_version: 1,
            file: FileId {
                home_authority: 3,
                home_generation: 3,
                local_ino: 9,
            },
            inode_version: 1,
            before_nlink: 1,
            inode_mode: libc::S_IFREG | 0o640,
            inode_uid: 100,
            inode_gid: 100,
            cred: Cred::root(),
            changed_at: 42,
            kind: FileLinkKind::Link {
                destination: self.name(2, "destination"),
            },
        }
    }
    fn prepare(&self, intent: &FileLinkIntent) -> Vec<ParticipantPrepareReceipt> {
        intent
            .participants()
            .unwrap()
            .keys()
            .map(|id| {
                self.store(*id as usize)
                    .prepare_file_link(intent.clone())
                    .unwrap()
                    .receipt
            })
            .collect()
    }
}
impl Drop for Cluster {
    fn drop(&mut self) {
        std::fs::remove_file(&self.path).unwrap();
    }
}

#[test]
fn typed_file_commit_requires_all_roles_and_exact_home_evidence() {
    let mut cluster = Cluster::new();
    let intent = cluster.intent();
    let tx = intent.transaction;
    assert!(cluster.store(0).prepare_file_link(intent.clone()).is_err());
    let receipts = cluster.prepare(&intent);
    assert!(cluster
        .store(3)
        .commit(tx, intent.digest().unwrap(), receipts[..2].to_vec())
        .is_err());
    assert!(cluster
        .store(1)
        .commit(tx, intent.digest().unwrap(), receipts.clone())
        .is_err());
    assert!(cluster
        .store(3)
        .abort(tx, intent.digest().unwrap())
        .is_err());
    cluster
        .store(3)
        .commit(tx, intent.digest().unwrap(), receipts.clone())
        .unwrap();
    let evidence = cluster.store(3).file_commit_evidence(tx).unwrap();
    let mut wrong = evidence;
    wrong.authority = 0;
    assert!(cluster.store(1).import_file_commit(tx, wrong).is_err());
    cluster.store(1).import_file_commit(tx, evidence).unwrap();
    cluster.store(2).import_file_commit(tx, evidence).unwrap();
    for id in [1, 2, 3] {
        cluster.reopen(id);
        let state = cluster.store(id).file_link(tx).unwrap();
        assert!(state.committed && !state.aborted);
        assert_eq!(state.intent, intent);
        assert_eq!(state.prepared.receipt, receipts[id - 1]);
        assert_eq!(cluster.store(id).durable_prefix(), 2);
    }
    cluster
        .store(3)
        .commit(tx, intent.digest().unwrap(), receipts)
        .unwrap();
    cluster.store(1).import_file_commit(tx, evidence).unwrap();
    assert_eq!(cluster.store(1).durable_prefix(), 2);
}

#[test]
fn generic_receipt_cannot_substitute_for_file_prepare() {
    let cluster = Cluster::new();
    let intent = cluster.intent();
    let tx = intent.transaction;
    let mut receipts = vec![
        cluster
            .store(1)
            .prepare_file_link(intent.clone())
            .unwrap()
            .receipt,
    ];
    receipts.push(
        cluster
            .store(2)
            .prepare(tx, 2, vec![1, 2, 3], 17, intent.digest().unwrap())
            .unwrap()
            .receipt,
    );
    receipts.push(
        cluster
            .store(3)
            .prepare_file_link(intent.clone())
            .unwrap()
            .receipt,
    );
    assert!(cluster
        .store(3)
        .commit(tx, intent.digest().unwrap(), receipts)
        .is_err());
    assert_eq!(cluster.store(3).durable_prefix(), 1);
    assert!(!cluster.store(3).file_link(tx).unwrap().committed);
    assert!(cluster.store(2).prepare_file_link(intent.clone()).is_err());
    assert!(cluster
        .store(1)
        .prepare(tx, 1, vec![1, 2, 3], 17, intent.digest().unwrap())
        .is_err());
}

#[test]
fn file_abort_covers_unprepared_members_and_fences_late_prepare_after_reopen() {
    let mut cluster = Cluster::new();
    let intent = cluster.intent();
    let tx = intent.transaction;
    cluster.store(3).prepare_file_link(intent.clone()).unwrap();
    cluster.store(1).prepare_file_link(intent.clone()).unwrap();
    assert!(cluster
        .store(1)
        .record_file_abort(intent.clone(), None)
        .is_err());
    cluster
        .store(3)
        .record_file_abort(intent.clone(), None)
        .unwrap();
    let evidence = cluster.store(3).file_abort_evidence(tx).unwrap();
    for id in [1, 2] {
        cluster
            .store(id)
            .record_file_abort(intent.clone(), Some(evidence))
            .unwrap();
    }
    assert!(cluster
        .store(0)
        .record_file_abort(intent.clone(), Some(evidence))
        .is_err());
    cluster.reopen(2);
    assert!(cluster.store(2).file_is_aborted(tx).unwrap());
    assert!(cluster.store(2).file_links().unwrap().is_empty());
    assert!(cluster.store(2).prepare_file_link(intent.clone()).is_err());
    assert!(cluster
        .store(2)
        .prepare(tx, 2, vec![1, 2, 3], 17, intent.digest().unwrap())
        .is_err());
    cluster
        .store(2)
        .record_file_abort(intent, Some(evidence))
        .unwrap();
    assert_eq!(cluster.store(2).durable_prefix(), 1);
}

#[test]
fn recovery_retains_older_decision_when_new_transaction_has_other_participants() {
    let mut cluster = Cluster::new();
    let first = cluster.intent();
    let receipts = cluster.prepare(&first);
    cluster
        .store(3)
        .commit(first.transaction, first.digest().unwrap(), receipts)
        .unwrap();
    // Authority2 still has only PREPARE. The next transaction excludes it.
    let mut second = first.clone();
    second.transaction.sequence += 1;
    second.inode_version += 1;
    second.before_nlink += 1;
    second.kind = FileLinkKind::Link {
        destination: cluster.name(0, "next"),
    };
    let receipts = cluster.prepare(&second);
    cluster
        .store(3)
        .commit(second.transaction, second.digest().unwrap(), receipts)
        .unwrap();
    cluster.reopen(3);
    let recovered = cluster.store(3).file_links().unwrap();
    assert_eq!(recovered.len(), 2);
    assert!(recovered.iter().all(|entry| entry.committed));
    let evidence = cluster
        .store(3)
        .file_commit_evidence(first.transaction)
        .unwrap();
    cluster
        .store(2)
        .import_file_commit(first.transaction, evidence)
        .unwrap();
    assert!(
        cluster
            .store(2)
            .file_link(first.transaction)
            .unwrap()
            .committed
    );
}

#[test]
fn file_commit_abort_race_has_one_durable_winner() {
    let mut cluster = Cluster::new();
    let intent = cluster.intent();
    let receipts = cluster.prepare(&intent);
    let gate = Arc::new(std::sync::Barrier::new(3));
    let committing = cluster.store(3).clone();
    let aborting = committing.clone();
    let a = gate.clone();
    let b = gate.clone();
    let commit_intent = intent.clone();
    let abort_intent = intent.clone();
    let commit = std::thread::spawn(move || {
        a.wait();
        committing.commit(
            commit_intent.transaction,
            commit_intent.digest().unwrap(),
            receipts,
        )
    });
    let abort = std::thread::spawn(move || {
        b.wait();
        aborting.record_file_abort(abort_intent, None)
    });
    gate.wait();
    let committed = commit.join().unwrap().is_ok();
    let aborted = abort.join().unwrap().is_ok();
    assert_ne!(committed, aborted);
    cluster.reopen(3);
    let state = cluster.store(3).file_link(intent.transaction).unwrap();
    assert_eq!((state.committed, state.aborted), (committed, aborted));
    assert_eq!(cluster.store(3).durable_prefix(), 2);
}

#[test]
fn participant_reopen_rejects_loss_of_coordinator_decision() {
    let mut cluster = Cluster::new();
    let intent = cluster.intent();
    let receipts = cluster.prepare(&intent);
    cluster
        .store(3)
        .commit(intent.transaction, intent.digest().unwrap(), receipts)
        .unwrap();
    cluster
        .store(1)
        .import_file_commit(
            intent.transaction,
            cluster
                .store(3)
                .file_commit_evidence(intent.transaction)
                .unwrap(),
        )
        .unwrap();
    cluster.stores[1] = None;
    cluster.stores[3] = None;
    let layout = cluster.layouts[3];
    cluster.mappings[3]
        .zero(
            layout.txn_journal_offset,
            layout.txn_journal_length as usize,
        )
        .unwrap();
    assert!(cluster.open(1).is_err());
}

#[test]
fn unprepared_abort_tombstones_fence_other_transaction_kinds_after_restart() {
    for file_first in [false, true] {
        let mut cluster = Cluster::new();
        let file = cluster.intent();
        let directory_id = FileId {
            local_ino: 10,
            ..file.file
        };
        let before = DirectoryView {
            removed: false,
            handle: DirectoryHandle::new(&cluster.manifest, directory_id, 1).unwrap(),
            mode: libc::S_IFDIR | 0o755,
            uid: 100,
            gid: 100,
        };
        let directory = DirectoryBarrierIntent {
            format_version: 3,
            removal: None,
            require_empty: false,
            manifest: cluster.manifest.encode(),
            transaction: file.transaction,
            after: DirectoryView {
                handle: DirectoryHandle::new(&cluster.manifest, directory_id, 2).unwrap(),
                mode: libc::S_IFDIR | 0o700,
                ..before.clone()
            },
            before,
            changed_at: 43,
        };
        if file_first {
            cluster.store(3).prepare_file_link(file.clone()).unwrap();
            cluster
                .store(3)
                .record_file_abort(file.clone(), None)
                .unwrap();
            let evidence = cluster
                .store(3)
                .file_abort_evidence(file.transaction)
                .unwrap();
            cluster
                .store(2)
                .record_file_abort(file.clone(), Some(evidence))
                .unwrap();
            cluster.reopen(2);
            assert!(cluster
                .store(2)
                .prepare_directory_barrier(directory.clone())
                .is_err());
            assert!(cluster
                .store(2)
                .record_directory_abort(directory, Some(evidence))
                .is_err());
            assert!(cluster.store(2).file_is_aborted(file.transaction).unwrap());
        } else {
            cluster
                .store(3)
                .prepare_directory_barrier(directory.clone())
                .unwrap();
            cluster
                .store(3)
                .record_directory_abort(directory.clone(), None)
                .unwrap();
            let evidence = cluster
                .store(3)
                .directory_abort_evidence(file.transaction)
                .unwrap();
            cluster
                .store(2)
                .record_directory_abort(directory, Some(evidence))
                .unwrap();
            cluster.reopen(2);
            assert!(cluster.store(2).prepare_file_link(file.clone()).is_err());
            assert!(cluster
                .store(2)
                .record_file_abort(file.clone(), Some(evidence))
                .is_err());
            assert!(cluster
                .store(2)
                .directory_is_aborted(file.transaction)
                .unwrap());
        }
        assert_eq!(cluster.store(2).durable_prefix(), 1);
        assert!(cluster.store(2).file_links().unwrap().is_empty());
        cluster.reopen(2);
        assert_eq!(cluster.store(2).durable_prefix(), 1);
    }
}

#[test]
fn file_decisions_require_only_distinct_name_and_inode_owners() {
    for (source_owner, destination_owner) in [(3, Some(3)), (1, Some(3)), (1, None)] {
        let mut cluster = Cluster::new();
        let mut intent = cluster.intent();
        intent.source = cluster.name(source_owner, "source");
        intent.kind = match destination_owner {
            Some(owner) => FileLinkKind::Link {
                destination: cluster.name(owner, "destination"),
            },
            None => FileLinkKind::Unlink,
        };
        let expected = if source_owner == 3 {
            vec![3]
        } else {
            vec![1, 3]
        };
        assert_eq!(
            intent
                .participants()
                .unwrap()
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            expected
        );
        let receipts = cluster.prepare(&intent);
        cluster
            .store(3)
            .commit(intent.transaction, intent.digest().unwrap(), receipts)
            .unwrap();
        let evidence = cluster
            .store(3)
            .file_commit_evidence(intent.transaction)
            .unwrap();
        for id in &expected {
            if *id != 3 {
                cluster
                    .store(*id as usize)
                    .import_file_commit(intent.transaction, evidence)
                    .unwrap();
            }
            cluster.reopen(*id as usize);
            assert!(
                cluster
                    .store(*id as usize)
                    .file_link(intent.transaction)
                    .unwrap()
                    .committed
            );
        }
        for id in 0..4 {
            if !expected.contains(&(id as u32)) {
                assert_eq!(cluster.store(id).durable_prefix(), 0);
                assert!(cluster.store(id).prepare_file_link(intent.clone()).is_err());
            }
        }
    }
}
