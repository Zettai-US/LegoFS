use super::*;
use legofs_common::namespace::{
    DirectoryMoveInode, DirectoryMoveIntent, DirectoryMoveReplacement, DirectoryTopologyEdge,
};
fn intent(cluster: &Cluster) -> DirectoryMoveIntent {
    let link = cluster.intent();
    let FileLinkKind::Link { destination } = link.kind else {
        unreachable!()
    };
    let root = cluster.manifest.root();
    let inode = |file| DirectoryMoveInode {
        version: 1,
        view: DirectoryView {
            removed: false,
            handle: DirectoryHandle::new(&cluster.manifest, file, 1).unwrap(),
            mode: libc::S_IFDIR | 0o755,
            uid: 0,
            gid: 0,
        },
        parent: root,
    };
    DirectoryMoveIntent {
        format_version: 1,
        manifest: cluster.manifest.encode(),
        transaction: TxId {
            coordinator_authority: 0,
            coordinator_generation: 3,
            sequence: 7,
        },
        source: link.source,
        source_version: 1,
        directory: inode(link.file),
        destination,
        replacement: Some(DirectoryMoveReplacement {
            name_version: 1,
            inode: inode(FileId {
                home_authority: 2,
                home_generation: 3,
                local_ino: 19,
            }),
        }),
        ancestry: vec![DirectoryTopologyEdge {
            file: root,
            parent: root,
            version: 1,
            control_epoch: 1,
        }],
        cred: Cred::root(),
        changed_at: 42,
    }
}
#[test]
fn move_decision_requires_all_members_and_retains_topology_slot_after_reopen() {
    let mut cluster = Cluster::new();
    let intent = intent(&cluster);
    let tx = intent.transaction;
    let receipts: Vec<_> = (0..4)
        .map(|id| {
            cluster
                .store(id)
                .prepare_directory_move(intent.clone())
                .unwrap()
                .receipt
        })
        .collect();
    assert!(cluster
        .store(0)
        .commit(tx, intent.digest().unwrap(), receipts[..3].to_vec())
        .is_err());
    assert!(cluster
        .store(1)
        .commit(tx, intent.digest().unwrap(), receipts.clone())
        .is_err());
    assert!(cluster
        .store(0)
        .abort(tx, intent.digest().unwrap())
        .is_err());
    cluster
        .store(0)
        .commit(tx, intent.digest().unwrap(), receipts.clone())
        .unwrap();
    let proof = cluster.store(0).move_commit_evidence(tx).unwrap();
    for id in 1..4 {
        assert!(cluster.store(id).import_rename_commit(tx, proof).is_err());
        cluster.store(id).import_move_commit(tx, proof).unwrap();
    }
    let mut next = intent.clone();
    next.transaction.sequence += 1;
    for id in 0..4 {
        cluster.reopen(id);
        let actual = cluster.store(id).directory_move(tx).unwrap();
        assert_eq!(actual.intent, intent);
        assert_eq!(actual.prepared.receipt, receipts[id]);
        assert!(actual.committed);
        assert_eq!(cluster.store(id).pending_topology().unwrap(), Some(tx));
        let prefix = cluster.store(id).durable_prefix();
        assert!(cluster
            .store(id)
            .prepare_directory_move(next.clone())
            .is_err());
        assert_eq!(cluster.store(id).durable_prefix(), prefix);
    }
    cluster.store(1).import_move_commit(tx, proof).unwrap();
    // Pending topology never becomes a common root/global file transaction lock.
    let mut link = cluster.intent();
    link.transaction.sequence = 100;
    cluster.store(3).prepare_file_link(link).unwrap();
}
#[test]
fn generic_prepare_cannot_supply_a_directory_move_receipt() {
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
    assert!(cluster
        .store(0)
        .prepare_directory_move(intent.clone())
        .is_err());
    for id in 1..4 {
        receipts.push(
            cluster
                .store(id)
                .prepare_directory_move(intent.clone())
                .unwrap()
                .receipt,
        );
    }
    assert!(cluster
        .store(0)
        .commit(tx, intent.digest().unwrap(), receipts)
        .is_err());
    assert_eq!(cluster.store(0).pending_topology().unwrap(), None);
}
#[test]
fn move_abort_fences_other_kinds_and_does_not_release_topology() {
    for move_first in [false, true] {
        let mut cluster = Cluster::new();
        let intent = intent(&cluster);
        let tx = intent.transaction;
        let mut link = cluster.intent();
        link.transaction = tx;
        link.file.home_authority = 0;
        if move_first {
            cluster
                .store(0)
                .prepare_directory_move(intent.clone())
                .unwrap();
            cluster
                .store(0)
                .record_move_abort(intent.clone(), None)
                .unwrap();
            let proof = cluster.store(0).move_abort_evidence(tx).unwrap();
            cluster
                .store(1)
                .record_move_abort(intent.clone(), Some(proof))
                .unwrap();
            cluster.reopen(0);
            cluster.reopen(1);
            assert_eq!(cluster.store(0).pending_topology().unwrap(), Some(tx));
            assert!(cluster.store(1).move_is_aborted(tx).unwrap());
            assert!(cluster.store(1).prepare_file_link(link).is_err());
            assert!(cluster.store(1).prepare_directory_move(intent).is_err());
        } else {
            cluster.store(0).prepare_file_link(link.clone()).unwrap();
            cluster
                .store(0)
                .record_file_abort(link.clone(), None)
                .unwrap();
            let proof = cluster.store(0).file_abort_evidence(tx).unwrap();
            cluster
                .store(1)
                .record_file_abort(link, Some(proof))
                .unwrap();
            cluster.reopen(1);
            assert!(cluster.store(1).prepare_directory_move(intent).is_err());
        }
    }
}
#[test]
fn participant_recovery_rejects_lost_move_coordinator_decision() {
    for commit in [false, true] {
        let mut cluster = Cluster::new();
        let intent = intent(&cluster);
        let tx = intent.transaction;
        let receipts: Vec<_> = (0..4)
            .map(|id| {
                cluster
                    .store(id)
                    .prepare_directory_move(intent.clone())
                    .unwrap()
                    .receipt
            })
            .collect();
        if commit {
            cluster
                .store(0)
                .commit(tx, intent.digest().unwrap(), receipts)
                .unwrap();
            let proof = cluster.store(0).move_commit_evidence(tx).unwrap();
            cluster.store(1).import_move_commit(tx, proof).unwrap();
        } else {
            cluster
                .store(0)
                .record_move_abort(intent.clone(), None)
                .unwrap();
            let proof = cluster.store(0).move_abort_evidence(tx).unwrap();
            cluster
                .store(1)
                .record_move_abort(intent.clone(), Some(proof))
                .unwrap();
        }
        cluster.reopen(1);
        cluster.stores[0] = None;
        cluster.stores[1] = None;
        let layout = cluster.layouts[0];
        // Corrupt only this fixture's coordinator journal, retaining peer record.
        cluster.mappings[0]
            .zero(
                layout.txn_journal_offset,
                layout.txn_journal_length as usize,
            )
            .unwrap();
        assert!(cluster.open(1).is_err());
    }
}

fn long_intent(cluster: &Cluster) -> DirectoryMoveIntent {
    let mut oversized = intent(cluster);
    let root = cluster.manifest.root();
    let node = |i: u64| FileId {
        home_authority: 0,
        home_generation: 3,
        local_ino: 100 + i,
    };
    oversized.destination.directory = DirectoryHandle::new(&cluster.manifest, node(0), 1).unwrap();
    oversized.replacement.as_mut().unwrap().inode.parent = node(0);
    oversized.ancestry = (0..128)
        .map(|i| DirectoryTopologyEdge {
            file: node(i),
            parent: if i == 127 { root } else { node(i + 1) },
            version: 1,
            control_epoch: 1,
        })
        .collect();
    oversized.ancestry.push(DirectoryTopologyEdge {
        file: root,
        parent: root,
        version: 1,
        control_epoch: 1,
    });
    oversized.validate().unwrap();
    oversized
}

#[test]
fn long_move_prepare_and_abort_are_complete_durable_records() {
    for committed in [false, true] {
        let mut cluster = Cluster::new();
        let intent = long_intent(&cluster);
        let tx = intent.transaction;
        let receipts: Vec<_> = (0..4)
            .map(|id| {
                cluster
                    .store(id)
                    .prepare_directory_move(intent.clone())
                    .unwrap()
                    .receipt
            })
            .collect();
        assert!(receipts[0].durable.durable_seq > 1);
        for id in 0..4 {
            cluster.reopen(id);
            assert_eq!(cluster.store(id).directory_move(tx).unwrap().intent, intent);
        }
        if committed {
            cluster
                .store(0)
                .commit(tx, intent.digest().unwrap(), receipts.clone())
                .unwrap();
            let proof = cluster.store(0).move_commit_evidence(tx).unwrap();
            for id in 1..4 {
                cluster.store(id).import_move_commit(tx, proof).unwrap();
            }
        } else {
            cluster
                .store(0)
                .record_move_abort(intent.clone(), None)
                .unwrap();
            let proof = cluster.store(0).move_abort_evidence(tx).unwrap();
            for id in 1..4 {
                cluster
                    .store(id)
                    .record_move_abort(intent.clone(), Some(proof))
                    .unwrap();
            }
        }
        for id in 0..4 {
            cluster.reopen(id);
            let actual = cluster.store(id).directory_move(tx).unwrap();
            assert_eq!(actual.prepared.receipt, receipts[id]);
            assert_eq!(actual.committed, committed);
            assert_eq!(actual.aborted, !committed);
            assert_eq!(cluster.store(id).pending_topology().unwrap(), Some(tx));
        }
    }
}
fn discard_last_anchor(cluster: &mut Cluster, id: usize) {
    let reader = &cluster.readers[&(id as u32)];
    let prefix = reader.read_prefix().unwrap();
    cluster.stores[id] = None;
    cluster.mappings[id]
        .zero(
            reader.anchor_offset(prefix.anchor_generation).unwrap(),
            4096,
        )
        .unwrap();
    assert_eq!(
        reader.read_prefix().unwrap().durable_seq,
        prefix.durable_seq - 1
    );
}
#[test]
fn incomplete_prepare_cannot_ack_or_change_identity_and_can_resume() {
    let mut cluster = Cluster::new();
    let intent = long_intent(&cluster);
    let tx = intent.transaction;
    let old = cluster
        .store(0)
        .prepare_directory_move(intent.clone())
        .unwrap()
        .receipt;
    discard_last_anchor(&mut cluster, 0);
    cluster.reopen(0);
    assert!(cluster.store(0).directory_moves().unwrap().is_empty());
    assert_eq!(cluster.store(0).pending_topology().unwrap(), Some(tx));
    let mut altered = intent.clone();
    altered.changed_at += 1;
    assert!(cluster.store(0).prepare_directory_move(altered).is_err());
    let mut next = intent.clone();
    next.transaction.sequence += 1;
    assert!(cluster.store(0).prepare_directory_move(next).is_err());
    let mut receipts: Vec<_> = (0..4)
        .map(|id| {
            cluster
                .store(id)
                .prepare_directory_move(intent.clone())
                .unwrap()
                .receipt
        })
        .collect();
    let actual = receipts[0];
    assert!(actual.durable.durable_seq > old.durable.durable_seq);
    receipts[0] = old;
    assert!(cluster
        .store(0)
        .commit(tx, intent.digest().unwrap(), receipts.clone())
        .is_err());
    receipts[0] = actual;
    cluster
        .store(0)
        .commit(tx, intent.digest().unwrap(), receipts)
        .unwrap();
    cluster.reopen(0);
    assert!(cluster.store(0).directory_move(tx).unwrap().committed);
}
#[test]
fn incomplete_abort_never_becomes_a_decision_before_completion() {
    for prepared in [false, true] {
        let mut cluster = Cluster::new();
        let intent = long_intent(&cluster);
        let tx = intent.transaction;
        cluster
            .store(0)
            .prepare_directory_move(intent.clone())
            .unwrap();
        if prepared {
            cluster
                .store(1)
                .prepare_directory_move(intent.clone())
                .unwrap();
        }
        cluster
            .store(0)
            .record_move_abort(intent.clone(), None)
            .unwrap();
        let proof = cluster.store(0).move_abort_evidence(tx).unwrap();
        cluster
            .store(1)
            .record_move_abort(intent.clone(), Some(proof))
            .unwrap();
        discard_last_anchor(&mut cluster, 1);
        cluster.reopen(1);
        assert!(!cluster.store(1).move_is_aborted(tx).unwrap());
        assert_eq!(
            cluster.store(1).directory_moves().unwrap().len(),
            usize::from(prepared)
        );
        if prepared {
            let pending = cluster.store(1).directory_move(tx).unwrap();
            assert!(!pending.committed && !pending.aborted);
        }
        cluster
            .store(1)
            .record_move_abort(intent.clone(), Some(proof))
            .unwrap();
        cluster.reopen(1);
        assert!(cluster.store(1).move_is_aborted(tx).unwrap());
    }
}
#[test]
fn individually_valid_fragment_from_another_intent_is_rejected() {
    let mut cluster = Cluster::new();
    let other = Cluster::new();
    let intent = long_intent(&cluster);
    let mut different = long_intent(&other);
    different.cred.uid = 123;
    cluster.store(0).prepare_directory_move(intent).unwrap();
    other.store(0).prepare_directory_move(different).unwrap();
    cluster.stores[0] = None;
    let offset = cluster.readers[&0].record_offset(1).unwrap();
    let foreign = other.mappings[0]
        .read(other.readers[&0].record_offset(1).unwrap(), 4096)
        .unwrap();
    cluster.mappings[0].write(offset, &foreign).unwrap();
    // The copied slot has a valid journal checksum/sequence; the stream binding
    // must still reject it when combined with this intent's remaining fragments.
    assert!(cluster.readers[&0].read_record(1).is_ok());
    assert!(cluster.open(0).is_err());
}

#[test]
fn lost_body_draft_cancellation_fences_prepared_partial_and_unprepared_peers() {
    let mut cluster = Cluster::new();
    let intent = long_intent(&cluster);
    let tx = intent.transaction;
    for id in [0, 1, 2] {
        cluster
            .store(id)
            .prepare_directory_move(intent.clone())
            .unwrap();
    }
    discard_last_anchor(&mut cluster, 0);
    cluster.reopen(0);
    discard_last_anchor(&mut cluster, 2);
    cluster.reopen(2);
    assert!(cluster.store(0).directory_moves().unwrap().is_empty());
    // Recovery needs the retained TxId/digest, not the lost full request body.
    let cancelled = cluster.store(0).cancel_move_draft(tx).unwrap();
    assert_eq!(cancelled.mutation_digest, intent.digest().unwrap());
    let prefix = cluster.store(0).durable_prefix();
    assert_eq!(cluster.store(0).cancel_move_draft(tx).unwrap(), cancelled);
    assert_eq!(cluster.store(0).durable_prefix(), prefix);
    for id in 1..4 {
        cluster
            .store(id)
            .import_move_draft_cancellation(cancelled)
            .unwrap();
    }
    for id in 0..4 {
        cluster.reopen(id);
        assert!(cluster.store(id).move_is_aborted(tx).unwrap());
        assert!(cluster
            .store(id)
            .prepare_directory_move(intent.clone())
            .is_err());
        assert!(cluster
            .store(id)
            .prepare(
                tx,
                id as u32,
                vec![0, 1, 2, 3],
                17,
                intent.digest().unwrap()
            )
            .is_err());
        assert_eq!(
            cluster.store(id).pending_topology().unwrap(),
            if id == 3 { None } else { Some(tx) }
        );
    }
    assert!(cluster.store(1).directory_move(tx).unwrap().aborted);
    assert!(cluster.store(2).directory_moves().unwrap().is_empty());
    assert_eq!(cluster.store(0).cancel_move_draft(tx).unwrap(), cancelled);
    let before = cluster.store(2).durable_prefix();
    cluster
        .store(2)
        .import_move_draft_cancellation(cancelled)
        .unwrap();
    assert_eq!(cluster.store(2).durable_prefix(), before);
}
#[test]
fn complete_or_unobserved_prepare_cannot_be_cancelled_as_draft() {
    let mut cluster = Cluster::new();
    let intent = long_intent(&cluster);
    let tx = intent.transaction;
    cluster.store(0).prepare_directory_move(intent).unwrap();
    assert!(cluster.store(0).cancel_move_draft(tx).is_err());
    let prefix = cluster.readers[&0].read_prefix().unwrap();
    let offset = cluster.readers[&0]
        .anchor_offset(prefix.anchor_generation)
        .unwrap();
    let accepted = cluster.mappings[0].read(offset, 4096).unwrap();
    discard_last_anchor(&mut cluster, 0);
    cluster.reopen(0);
    assert!(cluster.store(0).directory_moves().unwrap().is_empty());
    // Simulate an accepted anchor that live state has not observed. Cancellation
    // must not claim absence from that stale in-memory prefix.
    cluster.mappings[0].write(offset, &accepted).unwrap();
    assert!(matches!(
        cluster.store(0).cancel_move_draft(tx),
        Err(AuthorityTransactionError::NotDurable)
    ));
    assert_eq!(cluster.readers[&0].read_prefix().unwrap(), prefix);
    cluster.reopen(0);
    assert!(cluster.store(0).cancel_move_draft(tx).is_err());
    assert!(cluster.store(1).cancel_move_draft(tx).is_err());
}
#[test]
fn draft_cancellation_requires_exact_retained_coordinator_evidence() {
    let mut cluster = Cluster::new();
    let intent = long_intent(&cluster);
    let tx = intent.transaction;
    cluster.store(0).prepare_directory_move(intent).unwrap();
    discard_last_anchor(&mut cluster, 0);
    cluster.reopen(0);
    let cancelled = cluster.store(0).cancel_move_draft(tx).unwrap();
    let mut altered = cancelled;
    altered.mutation_digest[0] ^= 1;
    assert!(cluster
        .store(1)
        .import_move_draft_cancellation(altered)
        .is_err());
    altered = cancelled;
    altered.decision.durable_seq -= 1;
    assert!(cluster
        .store(1)
        .import_move_draft_cancellation(altered)
        .is_err());
    assert_eq!(cluster.store(1).durable_prefix(), 0);
    cluster
        .store(1)
        .import_move_draft_cancellation(cancelled)
        .unwrap();
    cluster.reopen(1);
    cluster.stores[0] = None;
    cluster.stores[1] = None;
    let layout = cluster.layouts[0];
    cluster.mappings[0]
        .zero(
            layout.txn_journal_offset,
            layout.txn_journal_length as usize,
        )
        .unwrap();
    assert!(cluster.open(1).is_err());
}

#[test]
fn move_references_reconstruct_only_exact_original_record_kinds() {
    for long in [false, true] {
        let mut cluster = Cluster::new();
        let intent = if long {
            long_intent(&cluster)
        } else {
            intent(&cluster)
        };
        let tx = intent.transaction;
        let digest = intent.digest().unwrap();
        let prepare = cluster
            .store(0)
            .prepare_directory_move(intent.clone())
            .unwrap()
            .receipt
            .durable;
        let peer_prepare = cluster
            .store(1)
            .prepare_directory_move(intent.clone())
            .unwrap()
            .receipt
            .durable;
        for id in 0..4 {
            let store = cluster.store(id);
            let prefix = store.durable_prefix();
            assert_eq!(
                store.read_move_prepare(tx, digest, prepare).unwrap(),
                intent
            );
            assert!(store.read_move_abort(tx, digest, prepare).is_err());
            assert!(store.read_move_prepare(tx, digest, peer_prepare).is_err());
            let mut wrong = digest;
            wrong[0] ^= 1;
            assert!(store.read_move_prepare(tx, wrong, prepare).is_err());
            assert!(store
                .read_move_prepare(
                    TxId {
                        sequence: tx.sequence + 1,
                        ..tx
                    },
                    digest,
                    prepare
                )
                .is_err());
            let mut future = prepare;
            future.durable_seq += 1;
            assert!(store.read_move_prepare(tx, digest, future).is_err());
            let mut stale = prepare;
            stale.log_stream_generation += 1;
            assert!(store.read_move_prepare(tx, digest, stale).is_err());
            if long {
                let mut partial = prepare;
                partial.durable_seq -= 1;
                assert!(store.read_move_prepare(tx, digest, partial).is_err());
            }
            assert_eq!(store.durable_prefix(), prefix);
        }
        cluster
            .store(0)
            .record_move_abort(intent.clone(), None)
            .unwrap();
        let abort = cluster.store(0).move_abort_evidence(tx).unwrap();
        cluster
            .store(1)
            .record_move_abort(intent.clone(), Some(abort))
            .unwrap();
        let mut imported = abort;
        imported.authority = 1;
        imported.durable_seq = cluster.store(1).durable_prefix();
        for id in 0..4 {
            cluster.reopen(id);
            let store = cluster.store(id);
            let prefix = store.durable_prefix();
            assert_eq!(store.read_move_abort(tx, digest, abort).unwrap(), intent);
            assert!(store.read_move_prepare(tx, digest, abort).is_err());
            assert!(store.read_move_abort(tx, digest, imported).is_err());
            // Retained PREPARE is still readable; reading it cannot bypass ABORT.
            assert_eq!(
                store.read_move_prepare(tx, digest, prepare).unwrap(),
                intent
            );
            assert_eq!(store.durable_prefix(), prefix);
            assert_eq!(
                store.pending_topology().unwrap(),
                if id < 2 { Some(tx) } else { None }
            );
        }
    }
}

#[test]
fn move_reference_rejects_unaccepted_tail_and_draft_cancellation() {
    let mut cluster = Cluster::new();
    let intent = long_intent(&cluster);
    let tx = intent.transaction;
    let digest = intent.digest().unwrap();
    let prepare = cluster
        .store(0)
        .prepare_directory_move(intent.clone())
        .unwrap()
        .receipt
        .durable;
    discard_last_anchor(&mut cluster, 0);
    cluster.reopen(0);
    // The final record bytes still exist; only the accepted prefix authorizes it.
    assert!(cluster
        .store(1)
        .read_move_prepare(tx, digest, prepare)
        .is_err());
    let cancelled = cluster.store(0).cancel_move_draft(tx).unwrap();
    assert!(cluster
        .store(1)
        .read_move_prepare(tx, digest, cancelled.decision)
        .is_err());
    assert!(cluster
        .store(1)
        .read_move_abort(tx, digest, cancelled.decision)
        .is_err());
    assert_eq!(cluster.store(1).durable_prefix(), 0);
    cluster
        .store(1)
        .import_move_draft_cancellation(cancelled)
        .unwrap();
    assert!(cluster.store(1).prepare_directory_move(intent).is_err());
}
