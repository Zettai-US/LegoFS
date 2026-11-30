use legofs_common::{
    cred::Cred,
    metadata::metadata::Metadata,
    namespace::*,
    serving_transport::internal::{FileId, TxId},
};
use bincode::Options;
fn fixture(count: u32, replace: bool) -> (Vec<NamespaceShard>, DirectoryMoveIntent, FileId) {
    let manifest = NamespaceManifest::new([24; 16], 5, &(0..count).collect::<Vec<_>>()).unwrap();
    let id = |home, ino| FileId {
        home_authority: home % count,
        home_generation: 5,
        local_ino: ino,
    };
    let root = manifest.root();
    let old = id(0, 2);
    let new = id(1, 3);
    let moved = id(2, 4);
    let victim = id(3, 5);
    let child = id(2, 6);
    let handle = |file| DirectoryHandle::new(&manifest, file, 1).unwrap();
    let source = FileLinkName {
        directory: handle(old),
        name: b"source".to_vec(),
    };
    let destination = FileLinkName {
        directory: handle(new),
        name: b"target".to_vec(),
    };
    let mut shards: Vec<_> = (0..count)
        .map(|a| NamespaceShard::new(manifest.clone(), a).unwrap())
        .collect();
    for shard in &mut shards {
        let mut batch = NamespaceBatch::default();
        for (file, parent) in [
            (root, root),
            (old, root),
            (new, root),
            (moved, old),
            (victim, new),
            (child, moved),
        ] {
            if file.home_authority != shard.authority() {
                continue;
            }
            let mut metadata = Metadata::new_dir(0o755, 10, 20, 1);
            metadata.ino = file.local_ino;
            metadata.home_authority = Some(file.home_authority);
            metadata.home_generation = 5;
            batch.inodes.push(InodeUpdate {
                file,
                expected_version: None,
                after: Some(NamespaceInode {
                    metadata,
                    symlink_target: None,
                    parent: Some(parent),
                    control_epoch: 1,
                }),
            });
        }
        for (parent, name, file) in [
            (root, b"old".as_slice(), old),
            (root, b"new", new),
            (old, b"source", moved),
            (moved, b"child", child),
        ]
        .iter()
        .copied()
        .chain(replace.then_some((new, b"target".as_slice(), victim)))
        {
            if manifest.route(parent, name).unwrap().authority != shard.authority() {
                continue;
            }
            batch.dentries.push(DentryUpdate {
                parent,
                name: name.to_vec(),
                expected_version: None,
                after: Some(file),
                after_is_directory: true,
                modified_at: 1,
            });
        }
        if !batch.inodes.is_empty() || !batch.dentries.is_empty() {
            shard.replay(1, &batch).unwrap();
        }
    }
    let view = |file, parent| DirectoryMoveInode {
        version: 1,
        view: DirectoryView {
            removed: false,
            handle: handle(file),
            mode: libc::S_IFDIR | 0o755,
            uid: 10,
            gid: 20,
        },
        parent,
    };
    let intent = DirectoryMoveIntent {
        format_version: 1,
        manifest: manifest.encode(),
        transaction: TxId {
            coordinator_authority: root.home_authority,
            coordinator_generation: 5,
            sequence: 7,
        },
        source,
        source_version: 1,
        directory: view(moved, old),
        destination,
        replacement: replace.then(|| DirectoryMoveReplacement {
            name_version: 1,
            inode: view(victim, new),
        }),
        ancestry: vec![
            DirectoryTopologyEdge {
                file: new,
                parent: root,
                version: 1,
                control_epoch: 1,
            },
            DirectoryTopologyEdge {
                file: root,
                parent: root,
                version: 1,
                control_epoch: 1,
            },
        ],
        cred: Cred::root(),
        changed_at: 42,
    };
    (shards, intent, child)
}
#[test]
fn move_preserves_descendant_keys_and_directory_handles() {
    for count in [1, 2, 4] {
        for replace in [false, true] {
            let (mut shards, intent, child) = fixture(count, replace);
            let moved = intent.directory.view.handle.file();
            let before_child = shards[child.home_authority as usize]
                .inode(child)
                .unwrap()
                .unwrap()
                .clone();
            let child_owner = shards[0]
                .manifest()
                .route(moved, b"child")
                .unwrap()
                .authority;
            let before_name = shards[child_owner as usize]
                .lookup(moved, b"child")
                .unwrap()
                .unwrap()
                .clone();
            for shard in &mut shards {
                let batch = intent.publication(shard).unwrap();
                assert!(batch.inodes.len() <= 2 && batch.dentries.len() <= 2);
                shard.replay(shard.sequence() + 1, &batch).unwrap();
                assert_eq!(
                    shard.applied_control(intent.transaction),
                    Some(intent.digest().unwrap())
                );
                assert!(intent.publication(shard).is_err());
            }
            let inode = &shards[moved.home_authority as usize]
                .inode(moved)
                .unwrap()
                .unwrap()
                .value;
            assert_eq!(inode.parent, Some(intent.destination.directory.file()));
            assert_eq!(
                inode.control_epoch,
                intent.directory.view.handle.control_epoch()
            );
            assert_eq!(inode.metadata.nlink, 2);
            assert_eq!(inode.metadata.ctime, 42);
            assert_eq!(
                shards[child.home_authority as usize]
                    .inode(child)
                    .unwrap()
                    .unwrap(),
                &before_child
            );
            assert_eq!(
                shards[child_owner as usize]
                    .lookup(moved, b"child")
                    .unwrap()
                    .unwrap(),
                &before_name
            );
            let manifest = shards[0].manifest();
            let old_owner = manifest
                .route(intent.source.directory.file(), &intent.source.name)
                .unwrap()
                .authority;
            let new_owner = manifest
                .route(
                    intent.destination.directory.file(),
                    &intent.destination.name,
                )
                .unwrap()
                .authority;
            assert!(shards[old_owner as usize]
                .lookup(intent.source.directory.file(), &intent.source.name)
                .unwrap()
                .is_none());
            assert_eq!(
                shards[new_owner as usize]
                    .lookup(
                        intent.destination.directory.file(),
                        &intent.destination.name
                    )
                    .unwrap()
                    .unwrap()
                    .value,
                moved
            );
            if let Some(r) = &intent.replacement {
                let victim = r.inode.view.handle.file();
                let inode = &shards[victim.home_authority as usize]
                    .inode(victim)
                    .unwrap()
                    .unwrap()
                    .value;
                assert_eq!(inode.metadata.nlink, 0);
                assert_eq!(inode.control_epoch, 2);
            }
        }
    }
}
#[test]
fn ancestry_requires_complete_acyclic_versioned_chain() {
    let (mut shards, intent, _) = fixture(4, true);
    let mut cycle = intent.clone();
    cycle.destination.directory = cycle.directory.view.handle.clone();
    cycle.ancestry.insert(
        0,
        DirectoryTopologyEdge {
            file: cycle.directory.view.handle.file(),
            parent: cycle.directory.parent,
            version: 1,
            control_epoch: 1,
        },
    );
    assert!(cycle.validate().is_err());
    let mut missing = intent.clone();
    missing.ancestry.pop();
    assert!(missing.validate().is_err());
    let mut skipped = intent.clone();
    skipped.ancestry.remove(0);
    assert!(skipped.validate().is_err());
    let mut wrong_coordinator = intent.clone();
    wrong_coordinator.transaction.coordinator_authority = 2;
    assert!(wrong_coordinator.validate().is_err());
    let edge = &intent.ancestry[0];
    let shard = &mut shards[edge.file.home_authority as usize];
    let mut after = shard.inode(edge.file).unwrap().unwrap().value.clone();
    after.parent = Some(intent.directory.view.handle.file());
    after.control_epoch += 1;
    shard
        .replay(
            2,
            &NamespaceBatch {
                inodes: vec![InodeUpdate {
                    file: edge.file,
                    expected_version: Some(1),
                    after: Some(after),
                }],
                ..NamespaceBatch::default()
            },
        )
        .unwrap();
    assert!(intent.publication(shard).is_err());
    let mut changed = intent.clone();
    changed.cred.uid = 99;
    assert_ne!(changed.digest().unwrap(), intent.digest().unwrap());
    let mut encoded = bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_little_endian()
        .serialize(&intent)
        .unwrap();
    encoded[..4].copy_from_slice(&2u32.to_le_bytes());
    assert!(bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_little_endian()
        .deserialize::<DirectoryMoveIntent>(&encoded)
        .is_err());
}
#[test]
fn replacement_checks_children_on_foreign_shard_and_noop_keeps_nonempty_source() {
    let (mut shards, intent, _) = fixture(4, true);
    let victim = intent
        .replacement
        .as_ref()
        .unwrap()
        .inode
        .view
        .handle
        .file();
    let name = (0..1000)
        .map(|i| format!("foreign-{i}").into_bytes())
        .find(|name| shards[0].manifest().route(victim, name).unwrap().authority == 2)
        .unwrap();
    let file = FileId {
        home_authority: 2,
        home_generation: 5,
        local_ino: 90,
    };
    let mut metadata = Metadata::new_file(0o640, 0, 0, 1);
    metadata.ino = 90;
    metadata.home_authority = Some(2);
    metadata.home_generation = 5;
    shards[2]
        .replay(
            2,
            &NamespaceBatch {
                dentries: vec![DentryUpdate {
                    parent: victim,
                    name,
                    expected_version: None,
                    after: Some(file),
                    after_is_directory: false,
                    modified_at: 1,
                }],
                inodes: vec![InodeUpdate {
                    file,
                    expected_version: None,
                    after: Some(NamespaceInode {
                        metadata,
                        symlink_target: None,
                        parent: None,
                        control_epoch: 1,
                    }),
                }],
                ..NamespaceBatch::default()
            },
        )
        .unwrap();
    assert!(intent.publication(&shards[2]).is_err());
    let (mut shards, mut noop, _) = fixture(4, false);
    noop.destination = noop.source.clone();
    noop.replacement = Some(DirectoryMoveReplacement {
        name_version: noop.source_version,
        inode: noop.directory.clone(),
    });
    noop.ancestry[0].file = noop.source.directory.file();
    for shard in &mut shards {
        let batch = noop.publication(shard).unwrap();
        assert!(batch.inodes.is_empty() && batch.dentries.is_empty());
        shard.replay(shard.sequence() + 1, &batch).unwrap();
    }
}
