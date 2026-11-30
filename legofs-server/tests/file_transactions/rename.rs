use super::*;
use legofs_common::namespace::{FileRenameIntent, RenameInode, RenameReplacement};
fn intent(cluster: &Cluster) -> FileRenameIntent {
    let link = cluster.intent();
    let FileLinkKind::Link { destination } = link.kind else {
        unreachable!()
    };
    FileRenameIntent {
        format_version: 1,
        manifest: link.manifest,
        transaction: link.transaction,
        source: link.source,
        source_version: link.source_version,
        inode: RenameInode {
            file: link.file,
            version: link.inode_version,
            nlink: link.before_nlink,
            mode: link.inode_mode,
            uid: link.inode_uid,
            gid: link.inode_gid,
        },
        destination,
        replacement: Some(RenameReplacement {
            name_version: 1,
            inode: RenameInode {
                file: FileId {
                    home_authority: 0,
                    home_generation: 3,
                    local_ino: 11,
                },
                version: 1,
                nlink: 1,
                mode: libc::S_IFREG | 0o600,
                uid: 200,
                gid: 200,
            },
        }),
        cred: link.cred,
        changed_at: link.changed_at,
    }
}
#[test]
fn replacement_requires_victim_home_and_recovers_exact_rename_decision() {
    let mut cluster = Cluster::new();
    let intent = intent(&cluster);
    let tx = intent.transaction;
    assert_eq!(
        intent
            .participants()
            .unwrap()
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        vec![0, 1, 2, 3]
    );
    let receipts: Vec<_> = (0..4)
        .map(|id| {
            cluster
                .store(id)
                .prepare_file_rename(intent.clone())
                .unwrap()
                .receipt
        })
        .collect();
    assert!(cluster
        .store(3)
        .commit(tx, intent.digest().unwrap(), receipts[1..].to_vec())
        .is_err());
    assert!(cluster
        .store(0)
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
    let evidence = cluster.store(3).rename_commit_evidence(tx).unwrap();
    for id in 0..3 {
        assert!(cluster.store(id).import_file_commit(tx, evidence).is_err());
        cluster
            .store(id)
            .import_rename_commit(tx, evidence)
            .unwrap();
    }
    for id in 0..4 {
        cluster.reopen(id);
        let recovered = cluster.store(id).file_rename(tx).unwrap();
        assert_eq!(recovered.intent, intent);
        assert_eq!(recovered.prepared.receipt, receipts[id]);
        assert!(recovered.committed && !recovered.aborted);
        assert!(cluster.store(id).file_links().unwrap().is_empty());
        assert_eq!(cluster.store(id).durable_prefix(), 2);
    }
    cluster.store(0).import_rename_commit(tx, evidence).unwrap();
    assert_eq!(cluster.store(0).durable_prefix(), 2);
}
#[test]
fn generic_prepare_cannot_supply_a_rename_role_receipt() {
    let cluster = Cluster::new();
    let intent = intent(&cluster);
    let tx = intent.transaction;
    let mut receipts = vec![
        cluster
            .store(0)
            .prepare(tx, 0, vec![0, 1, 2, 3], 17, intent.digest().unwrap())
            .unwrap()
            .receipt,
    ];
    for id in 1..4 {
        receipts.push(
            cluster
                .store(id)
                .prepare_file_rename(intent.clone())
                .unwrap()
                .receipt,
        );
    }
    assert!(cluster
        .store(3)
        .commit(tx, intent.digest().unwrap(), receipts)
        .is_err());
    assert_eq!(cluster.store(3).durable_prefix(), 1);
    assert!(cluster.store(0).prepare_file_rename(intent).is_err());
    assert!(cluster
        .store(1)
        .prepare_file_link(cluster.intent())
        .is_err());
}
#[test]
fn rename_and_link_abort_tombstones_fence_each_other_after_restart() {
    for rename_first in [false, true] {
        let mut cluster = Cluster::new();
        let rename = intent(&cluster);
        let link = cluster.intent();
        let tx = link.transaction;
        if rename_first {
            cluster
                .store(3)
                .prepare_file_rename(rename.clone())
                .unwrap();
            cluster
                .store(3)
                .record_rename_abort(rename.clone(), None)
                .unwrap();
            let evidence = cluster.store(3).rename_abort_evidence(tx).unwrap();
            cluster
                .store(2)
                .record_rename_abort(rename.clone(), Some(evidence))
                .unwrap();
            cluster.reopen(2);
            assert!(cluster.store(2).rename_is_aborted(tx).unwrap());
            assert!(cluster.store(2).prepare_file_link(link).is_err());
            assert!(cluster.store(2).prepare_file_rename(rename).is_err());
        } else {
            cluster.store(3).prepare_file_link(link.clone()).unwrap();
            cluster
                .store(3)
                .record_file_abort(link.clone(), None)
                .unwrap();
            let evidence = cluster.store(3).file_abort_evidence(tx).unwrap();
            cluster
                .store(2)
                .record_file_abort(link, Some(evidence))
                .unwrap();
            cluster.reopen(2);
            assert!(cluster.store(2).file_is_aborted(tx).unwrap());
            assert!(cluster.store(2).prepare_file_rename(rename).is_err());
        }
        assert!(cluster
            .store(2)
            .prepare(tx, 2, vec![0, 1, 2, 3], 17, [9; 32])
            .is_err());
        assert_eq!(cluster.store(2).durable_prefix(), 1);
    }
}

#[test]
fn rename_recovery_requires_retained_coordinator_commit_or_abort() {
    for committed in [false, true] {
        let mut cluster = Cluster::new();
        let intent = intent(&cluster);
        let tx = intent.transaction;
        if committed {
            let receipts = (0..4)
                .map(|id| {
                    cluster
                        .store(id)
                        .prepare_file_rename(intent.clone())
                        .unwrap()
                        .receipt
                })
                .collect();
            cluster
                .store(3)
                .commit(tx, intent.digest().unwrap(), receipts)
                .unwrap();
            let evidence = cluster.store(3).rename_commit_evidence(tx).unwrap();
            cluster.store(1).import_rename_commit(tx, evidence).unwrap();
        } else {
            cluster
                .store(3)
                .prepare_file_rename(intent.clone())
                .unwrap();
            cluster
                .store(3)
                .record_rename_abort(intent.clone(), None)
                .unwrap();
            let evidence = cluster.store(3).rename_abort_evidence(tx).unwrap();
            cluster
                .store(1)
                .record_rename_abort(intent, Some(evidence))
                .unwrap();
        }
        cluster.reopen(1); // Exact proof is initially recoverable.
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
}
