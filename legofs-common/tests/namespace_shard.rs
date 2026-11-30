use legofs_common::metadata::metadata::Metadata;
use legofs_common::namespace::{
    DentryUpdate, InodeUpdate, NamespaceBatch, NamespaceInode, NamespaceJournal, NamespaceManifest,
    NamespaceShard,
};
use legofs_common::serving_transport::internal::FileId;

fn manifest() -> NamespaceManifest {
    NamespaceManifest::new([9; 16], 3, &[0]).unwrap()
}
fn id(ino: u64) -> FileId {
    FileId {
        home_authority: 0,
        home_generation: 3,
        local_ino: ino,
    }
}
fn inode(ino: u64, parent: Option<FileId>) -> InodeUpdate {
    let mut metadata = if parent.is_some() {
        Metadata::new_dir(0o755, 1, 1, 0)
    } else {
        Metadata::new_file(0o644, 1, 1, 0)
    };
    metadata.ino = ino;
    metadata.home_authority = Some(0);
    metadata.home_generation = 3;
    InodeUpdate {
        file: id(ino),
        expected_version: None,
        after: Some(NamespaceInode {
            symlink_target: None,
            metadata,
            parent,
            control_epoch: 1,
        }),
    }
}
fn name(parent: u64, name: &[u8], child: u64) -> DentryUpdate {
    DentryUpdate {
        after_is_directory: false,
        modified_at: 1,
        parent: id(parent),
        name: name.to_vec(),
        expected_version: None,
        after: Some(id(child)),
    }
}
fn directory_name(parent: u64, name_bytes: &[u8], child: u64) -> DentryUpdate {
    DentryUpdate {
        after_is_directory: true,
        ..name(parent, name_bytes, child)
    }
}
fn root_batch() -> NamespaceBatch {
    NamespaceBatch {
        control: None,
        truncate: None,
        dentries: vec![],
        inodes: vec![inode(1, Some(id(1)))],
    }
}
struct Temp(std::path::PathBuf);
impl Temp {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "legofs-namespace-shard-{}-{}",
            std::process::id(),
            rand::random::<u64>()
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn path(&self) -> std::path::PathBuf {
        self.0.join("namespace.wal")
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn directory_move_preserves_all_descendant_keys_and_replays() {
    let temp = Temp::new();
    let mut journal = NamespaceJournal::create_new(&temp.path(), manifest(), 0).unwrap();
    let mut initial = root_batch();
    initial.inodes.extend([
        inode(2, Some(id(1))),
        inode(3, Some(id(1))),
        inode(4, Some(id(2))),
    ]);
    initial.dentries.extend([
        directory_name(1, b"a", 2),
        directory_name(1, b"b", 3),
        directory_name(2, b"tree", 4),
    ]);
    for n in 5..1005 {
        initial.inodes.push(inode(n, None));
        initial
            .dentries
            .push(name(4, format!("file-{n}").as_bytes(), n));
    }
    journal.append(&initial).unwrap();
    let mut moved = journal
        .state()
        .unwrap()
        .inode(id(4))
        .unwrap()
        .unwrap()
        .value
        .clone();
    moved.parent = Some(id(3));
    moved.control_epoch += 1;
    let update = NamespaceBatch {
        control: None,
        truncate: None,
        dentries: vec![
            DentryUpdate {
                after_is_directory: false,
                modified_at: 1,
                parent: id(2),
                name: b"tree".to_vec(),
                expected_version: Some(1),
                after: None,
            },
            directory_name(3, b"renamed", 4),
        ],
        inodes: vec![InodeUpdate {
            file: id(4),
            expected_version: Some(1),
            after: Some(moved),
        }],
    };
    journal.append(&update).unwrap();
    drop(journal);
    let recovered = NamespaceJournal::open(&temp.path(), manifest(), 0).unwrap();
    let state = recovered.state().unwrap();
    assert_eq!(state.sequence(), 2);
    assert!(state.lookup(id(2), b"tree").unwrap().is_none());
    assert_eq!(
        state.lookup(id(3), b"renamed").unwrap().unwrap().value,
        id(4)
    );
    assert_eq!(
        state.inode(id(4)).unwrap().unwrap().value.parent,
        Some(id(3))
    );
    let mut cursor = None;
    let mut names = std::collections::HashSet::new();
    loop {
        let page = state.entries(id(4), cursor.as_deref(), 37).unwrap();
        if page.is_empty() {
            break;
        }
        cursor = Some(page.last().unwrap().0.clone());
        for (name, entry) in page {
            assert_eq!(entry.version, 1, "move must not republish descendants");
            assert!(names.insert(name));
        }
    }
    assert_eq!(names.len(), 1000);
    assert_eq!(state.dentry_count(), 1003);
    assert_eq!(state.inode_count(), 1004);
    assert_eq!(state.directory_attributes(id(1)).unwrap().subdirectories, 2);
    assert_eq!(state.directory_attributes(id(2)).unwrap().subdirectories, 0);
    assert_eq!(state.directory_attributes(id(3)).unwrap().subdirectories, 1);
    let descendants = state.directory_attributes(id(4)).unwrap();
    assert_eq!(descendants.entries, 1000);
    assert_eq!(
        descendants.version, 1,
        "move must not rewrite descendant attributes"
    );
}

#[test]
fn stale_and_duplicate_batches_are_atomic_and_inodes_are_never_reused() {
    let mut state = NamespaceShard::new(manifest(), 0).unwrap();
    let mut initial = root_batch();
    initial.inodes.push(inode(2, None));
    initial.dentries.push(DentryUpdate {
        after_is_directory: false,
        ..name(1, b"file", 2)
    });
    state.replay(1, &initial).unwrap();
    let stale = NamespaceBatch {
        control: None,
        truncate: None,
        dentries: vec![name(1, b"new", 2), name(1, b"file", 2)],
        inodes: vec![],
    };
    assert!(state.replay(2, &stale).is_err());
    assert!(state.lookup(id(1), b"new").unwrap().is_none());
    assert_eq!(state.sequence(), 1);
    let duplicate = NamespaceBatch {
        control: None,
        truncate: None,
        dentries: vec![name(1, b"new", 2), name(1, b"new", 2)],
        inodes: vec![],
    };
    assert!(state.replay(2, &duplicate).is_err());
    assert!(state.replay(1, &initial).is_err());
    assert!(state.replay(3, &duplicate).is_err());
    // Detaching the final name must not implicitly erase an open inode.
    let detach = NamespaceBatch {
        control: None,
        truncate: None,
        dentries: vec![DentryUpdate {
            after_is_directory: false,
            modified_at: 1,
            parent: id(1),
            name: b"file".to_vec(),
            expected_version: Some(1),
            after: None,
        }],
        inodes: vec![],
    };
    state.replay(2, &detach).unwrap();
    assert!(state.inode(id(2)).unwrap().is_some());
    let reclaim = NamespaceBatch {
        control: None,
        truncate: None,
        dentries: vec![],
        inodes: vec![InodeUpdate {
            file: id(2),
            expected_version: Some(1),
            after: None,
        }],
    };
    state.replay(3, &reclaim).unwrap();
    assert_eq!(state.next_inode(), 3);
    assert!(state
        .replay(
            4,
            &NamespaceBatch {
                control: None,
                truncate: None,
                dentries: vec![],
                inodes: vec![inode(2, None)]
            }
        )
        .is_err());
}

#[test]
fn independent_shards_partition_a_shared_directory_without_parent_mutation() {
    let manifest = NamespaceManifest::new([9; 16], 3, &[0, 1, 2, 3]).unwrap();
    let mut shards: Vec<_> = (0..4)
        .map(|a| NamespaceShard::new(manifest.clone(), a).unwrap())
        .collect();
    shards[0].replay(1, &root_batch()).unwrap();
    for n in 0..1000 {
        let name = format!("child-{n}");
        let owner = manifest.route(id(1), name.as_bytes()).unwrap().authority;
        let shard = &mut shards[owner as usize];
        let update = NamespaceBatch {
            control: None,
            truncate: None,
            dentries: vec![DentryUpdate {
                after_is_directory: false,
                modified_at: 1,
                parent: id(1),
                name: name.into_bytes(),
                expected_version: None,
                after: Some(id(2)),
            }],
            inodes: vec![],
        };
        shard.replay(shard.sequence() + 1, &update).unwrap();
    }
    let mut names = std::collections::HashSet::new();
    for shard in &shards {
        assert!(shard.dentry_count() > 200);
        assert_eq!(
            shard.directory_attributes(id(1)).unwrap().entries,
            shard.dentry_count() as u64
        );
        for (name, _) in shard.entries(id(1), None, 4096).unwrap() {
            assert!(names.insert(name));
        }
    }
    assert_eq!(names.len(), 1000);
    assert_eq!(shards[0].inode(id(1)).unwrap().unwrap().version, 1);
    let candidate = (0..100)
        .map(|n| format!("wrong-{n}"))
        .find(|name| manifest.route(id(1), name.as_bytes()).unwrap().authority != 0)
        .unwrap();
    assert!(shards[0].lookup(id(1), candidate.as_bytes()).is_err());
}

#[test]
fn journal_rejects_wrong_identity_and_second_writer_without_modification() {
    let temp = Temp::new();
    let mut journal = NamespaceJournal::create_new(&temp.path(), manifest(), 0).unwrap();
    journal.append(&root_batch()).unwrap();
    let bytes = std::fs::read(temp.path()).unwrap();
    assert!(NamespaceJournal::open(&temp.path(), manifest(), 0).is_err());
    drop(journal);
    let foreign = NamespaceManifest::new([8; 16], 3, &[0]).unwrap();
    assert!(NamespaceJournal::open(&temp.path(), foreign, 0).is_err());
    assert_eq!(std::fs::read(temp.path()).unwrap(), bytes);
    let changed_map = NamespaceManifest::new([9; 16], 3, &[0, 1]).unwrap();
    assert!(NamespaceJournal::open(&temp.path(), changed_map, 0).is_err());
    assert_eq!(std::fs::read(temp.path()).unwrap(), bytes);
    assert!(NamespaceJournal::create_new(&temp.path(), manifest(), 0).is_err());
    assert_eq!(std::fs::read(temp.path()).unwrap(), bytes);
}

#[test]
fn torn_last_record_recovers_prefix_but_complete_corruption_is_not_repaired() {
    let temp = Temp::new();
    let mut journal = NamespaceJournal::create_new(&temp.path(), manifest(), 0).unwrap();
    journal.append(&root_batch()).unwrap();
    let prefix = std::fs::read(temp.path()).unwrap();
    journal
        .append(&NamespaceBatch {
            control: None,
            truncate: None,
            dentries: vec![],
            inodes: vec![inode(2, None)],
        })
        .unwrap();
    drop(journal);
    let all = std::fs::read(temp.path()).unwrap();
    for end in prefix.len()..all.len() {
        std::fs::write(temp.path(), &all[..end]).unwrap();
        let recovered = NamespaceJournal::open(&temp.path(), manifest(), 0).unwrap();
        assert_eq!(recovered.state().unwrap().sequence(), 1);
        assert_eq!(
            recovered.recovered_tail_bytes(),
            (end - prefix.len()) as u64
        );
        assert_eq!(std::fs::read(temp.path()).unwrap(), prefix);
    }
    for offset in [0, 8, 20, prefix.len(), prefix.len() + 8, all.len() - 1] {
        let mut corrupt = all.clone();
        corrupt[offset] ^= 1;
        std::fs::write(temp.path(), &corrupt).unwrap();
        assert!(NamespaceJournal::open(&temp.path(), manifest(), 0).is_err());
        assert_eq!(std::fs::read(temp.path()).unwrap(), corrupt);
    }
    std::fs::write(temp.path(), &all[..all.len() - 1]).unwrap();
    let mut recovered = NamespaceJournal::open(&temp.path(), manifest(), 0).unwrap();
    assert_eq!(
        recovered
            .append(&NamespaceBatch {
                control: None,
                truncate: None,
                dentries: vec![],
                inodes: vec![inode(2, None)]
            })
            .unwrap(),
        2
    );
    assert_eq!(std::fs::read(temp.path()).unwrap(), all);
}

#[test]
fn permission_changes_require_epoch_and_parent_changes_require_decision_or_epoch() {
    let mut state = NamespaceShard::new(manifest(), 0).unwrap();
    let mut initial = root_batch();
    initial
        .inodes
        .extend([inode(2, Some(id(1))), inode(3, Some(id(1)))]);
    state.replay(1, &initial).unwrap();
    let original = state.inode(id(2)).unwrap().unwrap().value.clone();
    for kind in 0..4 {
        let mut changed = original.clone();
        match kind {
            0 => changed.parent = Some(id(3)),
            1 => changed.metadata.uid += 1,
            2 => changed.metadata.gid += 1,
            _ => changed.metadata.mode ^= 0o002,
        }
        let batch = NamespaceBatch {
            control: None,
            truncate: None,
            dentries: vec![],
            inodes: vec![InodeUpdate {
                file: id(2),
                expected_version: Some(1),
                after: Some(changed),
            }],
        };
        assert!(state.replay(2, &batch).is_err());
        assert_eq!(state.inode(id(2)).unwrap().unwrap().value, original);
        let mut decided = batch;
        decided.control = Some(legofs_common::namespace::NamespaceControlPublication {
            transaction: legofs_common::serving_transport::internal::TxId {
                coordinator_authority: 0,
                coordinator_generation: manifest().format_generation(),
                sequence: 1,
            },
            mutation_digest: [7; 32],
        });
        // A control marker does not exempt chmod/chown from epoch checks.
        if kind == 0 {
            state.check(&decided).unwrap();
        } else {
            assert!(state.check(&decided).is_err());
        }
    }
}

#[test]
fn final_delete_attributes_survive_replay_and_every_torn_tail() {
    let temp = Temp::new();
    let mut journal = NamespaceJournal::create_new(&temp.path(), manifest(), 0).unwrap();
    let mut initial = root_batch();
    initial.inodes.push(inode(2, None));
    initial.dentries.push(DentryUpdate {
        modified_at: 10,
        ..name(1, b"last", 2)
    });
    journal.append(&initial).unwrap();
    let before = std::fs::read(temp.path()).unwrap();
    journal
        .append(&NamespaceBatch {
            control: None,
            truncate: None,
            dentries: vec![DentryUpdate {
                parent: id(1),
                name: b"last".to_vec(),
                expected_version: Some(1),
                after: None,
                after_is_directory: false,
                modified_at: 20,
            }],
            inodes: vec![],
        })
        .unwrap();
    let attributes = journal
        .state()
        .unwrap()
        .directory_attributes(id(1))
        .unwrap();
    assert_eq!(attributes.entries, 0);
    assert_eq!(attributes.modified_at, Some(20));
    assert_eq!(attributes.version, 2);
    assert_eq!(
        journal
            .state()
            .unwrap()
            .inode(id(1))
            .unwrap()
            .unwrap()
            .version,
        1
    );
    drop(journal);
    let complete = std::fs::read(temp.path()).unwrap();
    for end in before.len()..complete.len() {
        std::fs::write(temp.path(), &complete[..end]).unwrap();
        let recovered = NamespaceJournal::open(&temp.path(), manifest(), 0).unwrap();
        let attrs = recovered
            .state()
            .unwrap()
            .directory_attributes(id(1))
            .unwrap();
        assert_eq!(attrs.entries, 1);
        assert_eq!(attrs.modified_at, Some(10));
        assert_eq!(attrs.version, 1);
    }
    std::fs::write(temp.path(), &complete).unwrap();
    let recovered = NamespaceJournal::open(&temp.path(), manifest(), 0).unwrap();
    assert_eq!(
        recovered
            .state()
            .unwrap()
            .directory_attributes(id(1))
            .unwrap(),
        attributes
    );
}

#[test]
fn malformed_kind_is_atomic_and_replacement_updates_counts_without_inode_scan() {
    let mut shard = NamespaceShard::new(manifest(), 0).unwrap();
    let mut initial = root_batch();
    initial
        .inodes
        .extend([inode(2, Some(id(1))), inode(3, None)]);
    initial.dentries.push(directory_name(1, b"child", 2));
    shard.replay(1, &initial).unwrap();
    let before = shard.directory_attributes(id(1)).unwrap();
    let mut batch = NamespaceBatch {
        control: None,
        truncate: None,
        dentries: vec![DentryUpdate {
            parent: id(1),
            name: b"child".to_vec(),
            expected_version: Some(1),
            after: Some(id(3)),
            after_is_directory: true,
            modified_at: 30,
        }],
        inodes: vec![],
    };
    assert!(shard.replay(2, &batch).is_err());
    assert_eq!(shard.directory_attributes(id(1)).unwrap(), before);
    assert_eq!(shard.lookup(id(1), b"child").unwrap().unwrap().value, id(2));
    batch.dentries[0].after_is_directory = false;
    shard.replay(2, &batch).unwrap();
    let after = shard.directory_attributes(id(1)).unwrap();
    assert_eq!(after.entries, 1);
    assert_eq!(after.subdirectories, 0);
    assert_eq!(after.modified_at, Some(30));
    batch.dentries[0].expected_version = Some(2);
    batch.dentries[0].after = None;
    batch.dentries[0].after_is_directory = true;
    assert!(shard.replay(3, &batch).is_err());
    assert_eq!(shard.directory_attributes(id(1)).unwrap(), after);
}

#[test]
fn old_journal_format_is_rejected_without_truncation_or_migration() {
    let temp = Temp::new();
    let journal = NamespaceJournal::create_new(&temp.path(), manifest(), 0).unwrap();
    drop(journal);
    let mut bytes = std::fs::read(temp.path()).unwrap();
    assert_eq!(&bytes[..8], b"LGNJ0006");
    for old in [
        b"LGNJ0001",
        b"LGNJ0002",
        b"LGNJ0003",
        b"LGNJ0004",
        b"LGNJ0005",
    ] {
        bytes[..8].copy_from_slice(old);
        bytes.extend_from_slice(b"incomplete old-format tail");
        std::fs::write(temp.path(), &bytes).unwrap();
        assert!(NamespaceJournal::open(&temp.path(), manifest(), 0).is_err());
        assert_eq!(std::fs::read(temp.path()).unwrap(), bytes);
    }
}

#[test]
fn raw_symlink_target_reopens_exactly_and_cannot_change_under_one_file_id() {
    let temp = Temp::new();
    let mut journal = NamespaceJournal::create_new(&temp.path(), manifest(), 0).unwrap();
    journal.append(&root_batch()).unwrap();
    let mut link = inode(2, None);
    let value = link.after.as_mut().unwrap();
    value.metadata.mode = libc::S_IFLNK | 0o777;
    value.symlink_target = Some(vec![b'.', b'/', 0xff]);
    value.metadata.size = 3;
    journal
        .append(&NamespaceBatch {
            control: None,
            truncate: None,
            inodes: vec![link.clone()],
            dentries: vec![name(1, b"link", 2)],
        })
        .unwrap();
    drop(journal);
    let journal = NamespaceJournal::open(&temp.path(), manifest(), 0).unwrap();
    let stored = journal.state().unwrap().inode(id(2)).unwrap().unwrap();
    assert_eq!(
        stored.value.symlink_target.as_deref(),
        Some([b'.', b'/', 0xff].as_slice())
    );
    assert!(stored.value.metadata.symlink_target.is_none());
    link.expected_version = Some(stored.version);
    link.after.as_mut().unwrap().symlink_target = Some(b"new".to_vec());
    assert!(journal
        .state()
        .unwrap()
        .check(&NamespaceBatch {
            control: None,
            truncate: None,
            inodes: vec![link],
            dentries: vec![]
        })
        .is_err());
    for target in [None, Some(vec![]), Some(vec![0]), Some(vec![b'x'; 4096])] {
        let mut value = stored.value.clone();
        value.metadata.size = target.as_ref().map_or(0, |target| target.len());
        value.symlink_target = target;
        let update = InodeUpdate {
            file: id(3),
            expected_version: None,
            after: Some(value),
        };
        let mut update = update;
        update.after.as_mut().unwrap().metadata.ino = 3;
        assert!(journal
            .state()
            .unwrap()
            .check(&NamespaceBatch {
                control: None,
                truncate: None,
                inodes: vec![update],
                dentries: vec![]
            })
            .is_err());
    }
}

#[test]
fn truncate_decisions_recover_without_publishing_inode_eof() {
    use legofs_common::{lifecycle::LifecycleFileAttributes, namespace::NamespaceTruncate};
    let temp = Temp::new();
    let mut journal = NamespaceJournal::create_new(&temp.path(), manifest(), 0).unwrap();
    journal.append(&root_batch()).unwrap();
    journal
        .append(&NamespaceBatch {
            inodes: vec![inode(2, None), inode(3, None)],
            ..Default::default()
        })
        .unwrap();
    let before = journal
        .state()
        .unwrap()
        .inode(id(2))
        .unwrap()
        .unwrap()
        .clone();
    let mut intent = NamespaceTruncate {
        file: id(2),
        expected_inode_version: before.version,
        previous: None,
        attributes: LifecycleFileAttributes {
            size: 17,
            mtime: 41,
            ctime: 42,
        },
    };
    let batch = |intent| NamespaceBatch {
        control: None,
        truncate: Some(intent),
        ..Default::default()
    };
    journal.append(&batch(intent.clone())).unwrap();
    assert_eq!(
        journal.state().unwrap().inode(id(2)).unwrap().unwrap(),
        &before
    );
    let original = std::fs::read(temp.path()).unwrap();
    assert!(journal.append(&batch(intent.clone())).is_err());
    assert_eq!(std::fs::read(temp.path()).unwrap(), original);
    intent.previous = Some(3);
    intent.expected_inode_version += 1;
    assert!(journal.append(&batch(intent.clone())).is_err());
    intent.expected_inode_version -= 1;
    intent.attributes.size = 0;
    journal.append(&batch(intent.clone())).unwrap();
    let mut peer = intent.clone();
    peer.file = id(3);
    peer.previous = None;
    peer.attributes.size = 999;
    let prefix = std::fs::read(temp.path()).unwrap();
    journal.append(&batch(peer.clone())).unwrap();
    let complete = std::fs::read(temp.path()).unwrap();
    drop(journal);
    let recovered = NamespaceJournal::open(&temp.path(), manifest(), 0).unwrap();
    let intents = recovered.state().unwrap().truncate_intents_after(0);
    assert_eq!(intents.len(), 3);
    assert_eq!(
        (intents[0].version, intents[0].value.attributes.size),
        (3, 17)
    );
    assert_eq!((intents[1].version, &intents[1].value), (4, &intent));
    assert_eq!((intents[2].version, &intents[2].value), (5, &peer));
    // One global data cursor must encounter the first file's decision before
    // advancing to the peer file, regardless of which caller asks to apply.
    let next = recovered.state().unwrap().next_truncate_after(3).unwrap();
    assert_eq!((next.version, next.value.file), (4, id(2)));
    let next = recovered.state().unwrap().next_truncate_after(4).unwrap();
    assert_eq!((next.version, next.value.file), (5, id(3)));
    assert!(recovered.state().unwrap().next_truncate_after(5).is_none());
    assert_eq!(
        recovered.state().unwrap().truncate_intents_after(4).len(),
        1
    );
    assert_eq!(
        recovered.state().unwrap().inode(id(2)).unwrap().unwrap(),
        &before
    );
    drop(recovered);
    // A torn final decision is absent, not a partial truncate authorization.
    for cut in prefix.len()..complete.len() {
        std::fs::write(temp.path(), &complete[..cut]).unwrap();
        let reopened = NamespaceJournal::open(&temp.path(), manifest(), 0).unwrap();
        assert!(reopened
            .state()
            .unwrap()
            .truncate_intents_after(4)
            .is_empty());
        assert_eq!(std::fs::read(temp.path()).unwrap(), prefix);
    }
    let mut corrupt = complete;
    *corrupt.last_mut().unwrap() ^= 1;
    std::fs::write(temp.path(), &corrupt).unwrap();
    assert!(NamespaceJournal::open(&temp.path(), manifest(), 0).is_err());
    assert_eq!(std::fs::read(temp.path()).unwrap(), corrupt);
}

#[test]
fn control_application_is_atomic_recovered_and_distinct_from_name_absence() {
    use legofs_common::namespace::NamespaceControlPublication;
    use legofs_common::serving_transport::internal::TxId;
    let temp = Temp::new();
    let mut journal = NamespaceJournal::create_new(&temp.path(), manifest(), 0).unwrap();
    let mut initial = root_batch();
    initial.inodes.push(inode(2, None));
    initial.dentries.push(name(1, b"same-name", 2));
    journal.append(&initial).unwrap();
    let control = NamespaceControlPublication {
        transaction: TxId {
            coordinator_authority: 0,
            coordinator_generation: 3,
            sequence: 9,
        },
        mutation_digest: [7; 32],
    };
    let mut removing = NamespaceBatch {
        control: Some(control.clone()),
        truncate: None,
        dentries: vec![DentryUpdate {
            parent: id(1),
            name: b"same-name".to_vec(),
            expected_version: Some(99),
            after: None,
            after_is_directory: false,
            modified_at: 42,
        }],
        inodes: vec![],
    };
    // A rejected after-image cannot leave a transaction application marker.
    assert!(journal.append(&removing).is_err());
    assert_eq!(
        journal
            .state()
            .unwrap()
            .applied_control(control.transaction),
        None
    );
    assert_eq!(
        journal
            .state()
            .unwrap()
            .lookup(id(1), b"same-name")
            .unwrap()
            .unwrap()
            .value,
        id(2)
    );
    removing.dentries[0].expected_version = Some(1);
    journal.append(&removing).unwrap();
    assert_eq!(
        journal
            .state()
            .unwrap()
            .applied_control(control.transaction),
        Some([7; 32])
    );
    assert!(journal
        .state()
        .unwrap()
        .lookup(id(1), b"same-name")
        .unwrap()
        .is_none());
    journal
        .append(&NamespaceBatch {
            control: None,
            truncate: None,
            dentries: vec![name(1, b"same-name", 3)],
            inodes: vec![inode(3, None)],
        })
        .unwrap();
    drop(journal);
    let mut journal = NamespaceJournal::open(&temp.path(), manifest(), 0).unwrap();
    assert_eq!(
        journal
            .state()
            .unwrap()
            .applied_control(control.transaction),
        Some([7; 32])
    );
    assert_eq!(
        journal
            .state()
            .unwrap()
            .lookup(id(1), b"same-name")
            .unwrap()
            .unwrap()
            .value,
        id(3)
    );
    // Even with a current dentry version, repeated application cannot remove
    // the new binding. Identity conflicts are not idempotent success.
    removing.dentries[0].expected_version = Some(3);
    assert!(journal.append(&removing).is_err());
    removing.control.as_mut().unwrap().mutation_digest = [8; 32];
    assert!(journal.append(&removing).is_err());
    assert_eq!(
        journal
            .state()
            .unwrap()
            .lookup(id(1), b"same-name")
            .unwrap()
            .unwrap()
            .value,
        id(3)
    );
    let mut marker_only = NamespaceBatch {
        control: Some(control),
        ..Default::default()
    };
    marker_only.control.as_mut().unwrap().transaction.sequence += 1;
    let tx = marker_only.control.as_ref().unwrap().transaction;
    journal.append(&marker_only).unwrap();
    drop(journal);
    let journal = NamespaceJournal::open(&temp.path(), manifest(), 0).unwrap();
    assert_eq!(journal.state().unwrap().applied_control(tx), Some([7; 32]));
}

#[test]
fn control_journal_rejects_previous_format_without_repairing_it() {
    let temp = Temp::new();
    let mut journal = NamespaceJournal::create_new(&temp.path(), manifest(), 0).unwrap();
    journal.append(&root_batch()).unwrap();
    drop(journal);
    let mut bytes = std::fs::read(temp.path()).unwrap();
    bytes[..8].copy_from_slice(b"LGNJ0004");
    std::fs::write(temp.path(), &bytes).unwrap();
    assert!(NamespaceJournal::open(&temp.path(), manifest(), 0).is_err());
    assert_eq!(std::fs::read(temp.path()).unwrap(), bytes);
}
