#[path = "namespace_file/fixture.rs"]
mod fixture;
use legofs_common::{
    metadata::metadata::Metadata,
    namespace::{
        DentryUpdate, FileLinkKind, FileRenameIntent, InodeUpdate, NamespaceBatch, NamespaceInode,
        NamespaceShard, RenameInode, RenameReplacement,
    },
    serving_transport::internal::FileId,
};
use bincode::Options;
use fixture::fixture;

fn inode(shards: &[NamespaceShard], file: FileId) -> RenameInode {
    let actual = shards[file.home_authority as usize]
        .inode(file)
        .unwrap()
        .unwrap();
    RenameInode {
        file,
        version: actual.version,
        nlink: actual.value.metadata.nlink,
        mode: actual.value.metadata.mode,
        uid: actual.value.metadata.uid,
        gid: actual.value.metadata.gid,
    }
}
fn setup(count: u32, replacement: bool) -> (Vec<NamespaceShard>, FileRenameIntent) {
    let (mut shards, link) = fixture(count);
    let FileLinkKind::Link { destination } = link.kind.clone() else {
        unreachable!()
    };
    let owner = destination
        .directory
        .route(shards[0].manifest(), &destination.name)
        .unwrap()
        .authority;
    let victim = FileId {
        home_authority: 0,
        home_generation: 5,
        local_ino: 10,
    };
    if replacement {
        for shard in &mut shards {
            let mut batch = NamespaceBatch::default();
            if shard.authority() == 0 {
                let mut metadata = Metadata::new_file(0o600, 30, 40, 1);
                metadata.ino = victim.local_ino;
                metadata.home_authority = Some(0);
                metadata.home_generation = 5;
                batch.inodes.push(InodeUpdate {
                    file: victim,
                    expected_version: None,
                    after: Some(NamespaceInode {
                        metadata,
                        parent: None,
                        control_epoch: 1,
                        symlink_target: None,
                    }),
                });
            }
            if shard.authority() == owner {
                batch.dentries.push(DentryUpdate {
                    parent: destination.directory.file(),
                    name: destination.name.clone(),
                    expected_version: None,
                    after: Some(victim),
                    after_is_directory: false,
                    modified_at: 1,
                });
            }
            if !batch.inodes.is_empty() || !batch.dentries.is_empty() {
                shard.replay(shard.sequence() + 1, &batch).unwrap();
            }
        }
    }
    let intent = FileRenameIntent {
        format_version: 1,
        manifest: link.manifest,
        transaction: link.transaction,
        source: link.source,
        source_version: link.source_version,
        inode: inode(&shards, link.file),
        replacement: replacement.then(|| RenameReplacement {
            name_version: shards[owner as usize]
                .lookup(destination.directory.file(), &destination.name)
                .unwrap()
                .unwrap()
                .version,
            inode: inode(&shards, victim),
        }),
        destination,
        cred: link.cred,
        changed_at: 42,
    };
    (shards, intent)
}
fn apply(shards: &mut [NamespaceShard], intent: &FileRenameIntent) {
    let batches: Vec<_> = intent
        .participants()
        .unwrap()
        .keys()
        .map(|id| {
            (
                *id as usize,
                intent.publication(&shards[*id as usize]).unwrap(),
            )
        })
        .collect();
    for (id, batch) in batches {
        let sequence = shards[id].sequence() + 1;
        shards[id].replay(sequence, &batch).unwrap();
    }
}
#[test]
fn file_move_and_replacement_preserve_source_and_retire_victim_link() {
    for count in [1, 4] {
        for replacement in [false, true] {
            let (mut shards, intent) = setup(count, replacement);
            if count == 4 {
                assert_eq!(
                    intent.participants().unwrap().len(),
                    if replacement { 4 } else { 3 }
                );
            }
            apply(&mut shards, &intent);
            let manifest = shards[0].manifest();
            let source_owner = intent
                .source
                .directory
                .route(manifest, &intent.source.name)
                .unwrap()
                .authority as usize;
            let destination_owner = intent
                .destination
                .directory
                .route(manifest, &intent.destination.name)
                .unwrap()
                .authority as usize;
            assert!(shards[source_owner]
                .lookup(intent.source.directory.file(), &intent.source.name)
                .unwrap()
                .is_none());
            assert_eq!(
                shards[destination_owner]
                    .lookup(
                        intent.destination.directory.file(),
                        &intent.destination.name
                    )
                    .unwrap()
                    .unwrap()
                    .value,
                intent.inode.file
            );
            let source = shards[intent.inode.file.home_authority as usize]
                .inode(intent.inode.file)
                .unwrap()
                .unwrap();
            assert_eq!(source.value.metadata.nlink, 1);
            assert_eq!(source.value.metadata.size, 1234);
            if let Some(victim) = &intent.replacement {
                assert_eq!(inode(&shards, victim.inode.file).nlink, 0);
            }
            for id in intent.participants().unwrap().keys() {
                assert!(intent.publication(&shards[*id as usize]).is_err());
            }
        }
    }
}
#[test]
fn rename_of_aliases_is_marker_only_and_keeps_both_names() {
    for count in [1, 4] {
        let (mut shards, link) = fixture(count);
        let batches: Vec<_> = link
            .participants()
            .unwrap()
            .keys()
            .map(|id| {
                (
                    *id as usize,
                    link.publication(&shards[*id as usize]).unwrap(),
                )
            })
            .collect();
        for (id, batch) in batches {
            let sequence = shards[id].sequence() + 1;
            shards[id].replay(sequence, &batch).unwrap();
        }
        let FileLinkKind::Link { destination } = link.kind else {
            unreachable!()
        };
        let owner = destination
            .directory
            .route(shards[0].manifest(), &destination.name)
            .unwrap()
            .authority as usize;
        let mut tx = link.transaction;
        tx.sequence += 1;
        let intent = FileRenameIntent {
            format_version: 1,
            manifest: link.manifest,
            transaction: tx,
            source: link.source,
            source_version: link.source_version,
            inode: inode(&shards, link.file),
            replacement: Some(RenameReplacement {
                name_version: shards[owner]
                    .lookup(destination.directory.file(), &destination.name)
                    .unwrap()
                    .unwrap()
                    .version,
                inode: inode(&shards, link.file),
            }),
            destination,
            cred: link.cred,
            changed_at: 999,
        };
        let mut impossible = intent.clone();
        impossible.inode.nlink = 1;
        impossible.replacement.as_mut().unwrap().inode.nlink = 1;
        assert!(impossible.validate().is_err());
        assert!(intent.is_noop());
        for id in intent.participants().unwrap().keys() {
            let batch = intent.publication(&shards[*id as usize]).unwrap();
            assert!(batch.dentries.is_empty() && batch.inodes.is_empty());
        }
        apply(&mut shards, &intent);
        assert_eq!(inode(&shards, link.file), intent.inode);
        for name in [&intent.source, &intent.destination] {
            let owner = name
                .directory
                .route(shards[0].manifest(), &name.name)
                .unwrap()
                .authority as usize;
            assert_eq!(
                shards[owner]
                    .lookup(name.directory.file(), &name.name)
                    .unwrap()
                    .unwrap()
                    .value,
                link.file
            );
        }
    }
}
#[test]
fn stale_replacement_and_encoding_cannot_authorize_a_publication() {
    let (shards, intent) = setup(4, true);
    let digest = intent.digest().unwrap();
    let mut stale = intent.clone();
    stale.replacement.as_mut().unwrap().inode.version += 1;
    assert_ne!(digest, stale.digest().unwrap());
    assert!(stale.publication(&shards[0]).is_err());
    let mut stale = intent.clone();
    stale.replacement.as_mut().unwrap().name_version += 1;
    assert!(stale.publication(&shards[2]).is_err());
    let mut invalid = intent.clone();
    invalid.inode.mode = libc::S_IFDIR | 0o755;
    assert!(invalid.validate().is_err());
    let mut invalid = intent.clone();
    invalid.destination = invalid.source.clone();
    assert!(invalid.validate().is_err());
    let mut changed = intent.clone();
    changed.cred.uid += 1;
    assert_ne!(digest, changed.digest().unwrap());
    let codec = bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_little_endian();
    let bytes = codec.serialize(&intent).unwrap();
    assert_eq!(
        codec.deserialize::<FileRenameIntent>(&bytes).unwrap(),
        intent
    );
    let mut wrong = bytes;
    wrong[..4].copy_from_slice(&2u32.to_le_bytes());
    assert!(codec.deserialize::<FileRenameIntent>(&wrong).is_err());
}

#[test]
fn rename_mesh_codec_preserves_typed_intent_and_rejects_malformed_payload() {
    use legofs_common::serving_transport::internal::{
        decode_internal, encode_internal, opcode, AuthorityInternalOp, DurableStreamRef,
    };
    let (_, intent) = setup(4, true);
    let decision = DurableStreamRef {
        authority: intent.transaction.coordinator_authority,
        format_generation: intent.transaction.coordinator_generation,
        log_stream_generation: 1,
        durable_seq: 2,
    };
    for (operation, expected) in [
        (
            AuthorityInternalOp::RenamePrepare {
                intent: intent.clone(),
            },
            opcode::RENAME_PREPARE,
        ),
        (
            AuthorityInternalOp::RenameApply {
                transaction: intent.transaction,
                decision,
            },
            opcode::RENAME_APPLY,
        ),
        (
            AuthorityInternalOp::RenameAbort { intent, decision },
            opcode::RENAME_ABORT,
        ),
    ] {
        assert_eq!(operation.opcode(), expected);
        let mut encoded = encode_internal(&operation).unwrap();
        assert_eq!(
            decode_internal::<AuthorityInternalOp>(&encoded).unwrap(),
            operation
        );
        assert!(decode_internal::<AuthorityInternalOp>(&encoded[..encoded.len() - 1]).is_err());
        encoded.push(0);
        assert!(decode_internal::<AuthorityInternalOp>(&encoded).is_err());
    }
}
