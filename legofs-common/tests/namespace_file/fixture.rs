use legofs_common::{
    cred::Cred,
    metadata::metadata::Metadata,
    namespace::{
        DentryUpdate, DirectoryHandle, FileLinkIntent, FileLinkKind, FileLinkName, InodeUpdate,
        NamespaceBatch, NamespaceInode, NamespaceManifest, NamespaceShard,
    },
    serving_transport::internal::{FileId, TxId},
};

pub(crate) fn fixture(count: u32) -> (Vec<NamespaceShard>, FileLinkIntent) {
    let manifest = NamespaceManifest::new([13; 16], 5, &(0..count).collect::<Vec<_>>()).unwrap();
    let home = count - 1;
    let source_owner = if count == 1 { 0 } else { 1 };
    let destination_owner = if count == 1 { 0 } else { 2 };
    let file = FileId {
        home_authority: home,
        home_generation: 5,
        local_ino: 9,
    };
    let directory = DirectoryHandle::new(&manifest, manifest.root(), 1).unwrap();
    let name = |owner, prefix: &str| FileLinkName {
        directory: directory.clone(),
        name: (0..1000)
            .map(|n| format!("{prefix}-{n}").into_bytes())
            .find(|name| manifest.route(manifest.root(), name).unwrap().authority == owner)
            .unwrap(),
    };
    let source = name(source_owner, "source");
    let destination = name(destination_owner, "destination");
    let mut shards: Vec<_> = (0..count)
        .map(|id| NamespaceShard::new(manifest.clone(), id).unwrap())
        .collect();
    for shard in &mut shards {
        let mut batch = NamespaceBatch::default();
        if shard.authority() == 0 {
            let mut metadata = Metadata::new_dir(0o755, 0, 0, 1);
            metadata.ino = manifest.root().local_ino;
            metadata.home_authority = Some(0);
            metadata.home_generation = 5;
            batch.inodes.push(InodeUpdate {
                file: manifest.root(),
                expected_version: None,
                after: Some(NamespaceInode {
                    metadata,
                    symlink_target: None,
                    parent: Some(manifest.root()),
                    control_epoch: 1,
                }),
            });
        }
        if shard.authority() == home {
            let mut metadata = Metadata::new_file(0o640, 10, 20, 1);
            metadata.ino = file.local_ino;
            metadata.home_authority = Some(home);
            metadata.home_generation = 5;
            metadata.size = 1234;
            batch.inodes.push(InodeUpdate {
                file,
                expected_version: None,
                after: Some(NamespaceInode {
                    metadata,
                    symlink_target: None,
                    parent: None,
                    control_epoch: 1,
                }),
            });
        }
        if shard.authority() == source_owner {
            batch.dentries.push(DentryUpdate {
                parent: directory.file(),
                name: source.name.clone(),
                expected_version: None,
                after: Some(file),
                after_is_directory: false,
                modified_at: 1,
            });
        }
        if !batch.inodes.is_empty() || !batch.dentries.is_empty() {
            shard.replay(1, &batch).unwrap();
        }
    }
    let intent = FileLinkIntent {
        format_version: 1,
        manifest: manifest.encode(),
        transaction: TxId {
            coordinator_authority: home,
            coordinator_generation: 5,
            sequence: 7,
        },
        source,
        source_version: 1,
        file,
        inode_version: 1,
        before_nlink: 1,
        inode_mode: libc::S_IFREG | 0o640,
        inode_uid: 10,
        inode_gid: 20,
        cred: Cred::root(),
        changed_at: 42,
        kind: FileLinkKind::Link { destination },
    };
    (shards, intent)
}
