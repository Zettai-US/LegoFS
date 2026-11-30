use legofs_common::namespace::{
    DentryUpdate, DirectoryHandle, FileLinkIntent, FileLinkKind, NamespaceBatch, NamespaceManifest,
    NamespaceShard,
};
use bincode::Options;

#[path = "namespace_file/fixture.rs"]
mod fixture;
use fixture::fixture;

fn apply(shards: &mut [NamespaceShard], intent: &FileLinkIntent) {
    // All preconditions are checked before this test applies any participant.
    // This helper is not a distributed prepare/decision implementation.
    let batches: Vec<_> = intent
        .participants()
        .unwrap()
        .keys()
        .map(|id| (*id, intent.publication(&shards[*id as usize]).unwrap()))
        .collect();
    for (id, batch) in batches {
        let shard = &mut shards[id as usize];
        shard.replay(shard.sequence() + 1, &batch).unwrap();
    }
}

#[test]
fn link_then_unlink_uses_only_role_owners_and_retains_last_inode() {
    for count in [1, 4] {
        let (mut shards, link) = fixture(count);
        let roles = link.participants().unwrap();
        if count == 4 {
            assert_eq!(roles.keys().copied().collect::<Vec<_>>(), vec![1, 2, 3]);
            assert!(
                !roles.contains_key(&0),
                "directory home is not an ordinary file participant"
            );
            assert!(link.publication(&shards[0]).is_err());
        } else {
            assert!(roles[&0].source && roles[&0].destination && roles[&0].inode);
        }
        let home = link.file.home_authority as usize;
        let source_owner = if count == 1 { 0 } else { 1 };
        let destination_owner = if count == 1 { 0 } else { 2 };
        let FileLinkKind::Link { destination } = &link.kind else {
            unreachable!()
        };
        apply(&mut shards, &link);
        assert_eq!(
            shards[home]
                .inode(link.file)
                .unwrap()
                .unwrap()
                .value
                .metadata
                .nlink,
            2
        );
        assert_eq!(
            shards[destination_owner]
                .lookup(destination.directory.file(), &destination.name)
                .unwrap()
                .unwrap()
                .value,
            link.file
        );
        assert!(link.publication(&shards[home]).is_err());
        let mut unlink = link.clone();
        unlink.kind = FileLinkKind::Unlink;
        unlink.transaction.sequence += 1;
        unlink.before_nlink = 2;
        unlink.inode_version = shards[home].inode(link.file).unwrap().unwrap().version;
        apply(&mut shards, &unlink);
        assert!(shards[source_owner]
            .lookup(link.source.directory.file(), &link.source.name)
            .unwrap()
            .is_none());
        assert_eq!(
            shards[home]
                .inode(link.file)
                .unwrap()
                .unwrap()
                .value
                .metadata
                .nlink,
            1
        );
        unlink.source = destination.clone();
        unlink.source_version = shards[destination_owner]
            .lookup(destination.directory.file(), &destination.name)
            .unwrap()
            .unwrap()
            .version;
        unlink.before_nlink = 1;
        unlink.inode_version = shards[home].inode(link.file).unwrap().unwrap().version;
        unlink.transaction.sequence += 1;
        apply(&mut shards, &unlink);
        let inode = &shards[home].inode(link.file).unwrap().unwrap().value;
        assert_eq!(inode.metadata.nlink, 0);
        assert_eq!(inode.metadata.size, 1234);
        assert_eq!(inode.metadata.ino, link.file.local_ino);
        assert_eq!(
            shards[home].applied_control(unlink.transaction),
            Some(unlink.digest().unwrap())
        );
    }
}

#[test]
fn stale_versions_and_occupied_destination_do_not_generate_publication() {
    let (mut shards, link) = fixture(4);
    let mut stale = link.clone();
    stale.source_version += 1;
    assert!(stale.publication(&shards[1]).is_err());
    stale = link.clone();
    stale.inode_version += 1;
    assert!(stale.publication(&shards[3]).is_err());
    stale = link.clone();
    stale.before_nlink += 1;
    assert!(stale.publication(&shards[3]).is_err());
    stale = link.clone();
    stale.inode_uid += 1;
    assert!(stale.publication(&shards[3]).is_err());
    let FileLinkKind::Link { destination } = &link.kind else {
        unreachable!()
    };
    shards[2]
        .replay(
            1,
            &NamespaceBatch {
                dentries: vec![DentryUpdate {
                    parent: destination.directory.file(),
                    name: destination.name.clone(),
                    expected_version: None,
                    after: Some(link.file),
                    after_is_directory: false,
                    modified_at: 2,
                }],
                ..Default::default()
            },
        )
        .unwrap();
    assert!(link.publication(&shards[2]).is_err());
    for shard in &shards {
        assert_eq!(shard.applied_control(link.transaction), None);
    }
}

#[test]
fn intent_digest_binds_preconditions_and_rejects_invalid_link_transitions() {
    let (_, intent) = fixture(4);
    let digest = intent.digest().unwrap();
    for field in 0..5 {
        let mut changed = intent.clone();
        match field {
            0 => changed.source_version += 1,
            1 => changed.inode_version += 1,
            2 => changed.before_nlink += 1,
            3 => changed.cred.uid += 1,
            _ => changed.changed_at += 1,
        }
        assert_ne!(changed.digest().unwrap(), digest);
    }
    let mut invalid = intent.clone();
    let mut alias = intent.source.clone();
    alias.directory = DirectoryHandle::new(
        &NamespaceManifest::decode(&intent.manifest).unwrap(),
        alias.directory.file(),
        2,
    )
    .unwrap();
    invalid.kind = FileLinkKind::Link { destination: alias };
    assert!(
        invalid.validate().is_err(),
        "one name is not two destinations because its epochs differ"
    );
    let mut invalid = intent.clone();
    invalid.inode_mode = libc::S_IFDIR | 0o755;
    assert!(invalid.validate().is_err());
    invalid = intent.clone();
    invalid.before_nlink = 0;
    assert!(invalid.validate().is_err());
    invalid = intent.clone();
    invalid.before_nlink = u32::MAX;
    assert!(invalid.validate().is_err());
    invalid = intent.clone();
    invalid.transaction.coordinator_authority = 1;
    assert!(invalid.validate().is_err());
    let codec = || {
        bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .with_little_endian()
    };
    let mut bytes = codec().serialize(&intent).unwrap();
    assert_eq!(
        codec().deserialize::<FileLinkIntent>(&bytes).unwrap(),
        intent
    );
    bytes[..4].copy_from_slice(&2u32.to_le_bytes());
    assert!(codec().deserialize::<FileLinkIntent>(&bytes).is_err());
}
