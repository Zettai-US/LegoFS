use legofs_common::namespace::{NamespaceManifest, NAMESPACE_BUCKETS};
use legofs_common::serving_transport::internal::FileId;

#[test]
fn persisted_assignment_is_independent_of_endpoint_order() {
    let manifest = NamespaceManifest::new([7; 16], 19, &[3, 1, 0, 2]).unwrap();
    let reopened = NamespaceManifest::decode(&manifest.encode()).unwrap();
    assert_eq!(reopened, manifest);
    reopened.verify_membership(&[2, 3, 1, 0]).unwrap();
    assert!(reopened.verify_membership(&[0, 1]).is_err());
    assert!(reopened.verify_membership(&[0, 1, 2, 2]).is_err());
    let parent = FileId {
        home_authority: 0,
        home_generation: 19,
        local_ino: 99,
    };
    let mut owners = [0usize; 4];
    for i in 0..4096 {
        let name = format!("file-{i}");
        let route = manifest.route(parent, name.as_bytes()).unwrap();
        assert!(route.bucket < NAMESPACE_BUCKETS as u16);
        assert_eq!(reopened.route(parent, name.as_bytes()).unwrap(), route);
        owners[route.authority as usize] += 1;
    }
    assert!(owners.iter().all(|n| *n > 800 && *n < 1250));
}

#[test]
fn manifest_rejects_corruption_old_formats_and_invalid_names() {
    let manifest = NamespaceManifest::new([1; 16], 2, &[0, 1]).unwrap();
    assert!(NamespaceManifest::new([0; 16], 2, &[0]).is_err());
    assert!(NamespaceManifest::new([1; 16], 0, &[0]).is_err());
    assert!(NamespaceManifest::new([1; 16], 2, &[0, 0]).is_err());
    assert!(NamespaceManifest::new([1; 16], 2, &[1]).is_err());
    let encoded = manifest.encode();
    for i in 0..encoded.len() {
        let mut bad = encoded.clone();
        bad[i] ^= 1;
        assert!(NamespaceManifest::decode(&bad).is_err(), "byte {}", i);
    }
    for length in 0..encoded.len() {
        assert!(NamespaceManifest::decode(&encoded[..length]).is_err());
    }
    let mut extended = encoded;
    extended.push(0);
    assert!(NamespaceManifest::decode(&extended).is_err());
    assert!(NamespaceManifest::decode(b"legacy metadata snapshot").is_err());
    for name in [b"".as_slice(), b".", b"..", b"a/b", b"a\0b"] {
        assert!(manifest.route(manifest.root(), name).is_err());
    }
    assert!(manifest.route(manifest.root(), &[0xff, 0xfe]).is_ok());
    let mut wrong = manifest.root();
    wrong.home_generation += 1;
    assert!(manifest.route(wrong, b"file").is_err());
}

#[test]
fn durable_format_and_name_hash_have_fixed_vectors() {
    let manifest = NamespaceManifest::new([7; 16], 19, &[0, 1, 2, 3]).unwrap();
    let encoded = manifest.encode();
    assert_eq!(encoded.len(), 1120);
    let checksum: String = encoded[1088..].iter().map(|b| format!("{b:02x}")).collect();
    assert_eq!(
        checksum,
        "78b5239e1441b473d8cb1b196e25e5c42802f794d549b02a19f3d2a6e2c0c07b"
    );
    let parent = FileId {
        home_authority: 0,
        home_generation: 19,
        local_ino: 99,
    };
    for (name, bucket, authority) in [
        (b"file".as_slice(), 116, 0),
        (b"file-0", 89, 1),
        (&[255, 254], 30, 2),
    ] {
        let route = manifest.route(parent, name).unwrap();
        assert_eq!((route.bucket, route.authority), (bucket, authority));
    }
}

fn reseal(bytes: &mut [u8]) {
    use sha2::{Digest, Sha256};
    let end = bytes.len() - 32;
    let digest = Sha256::digest(&bytes[..end]);
    bytes[end..].copy_from_slice(&digest);
}

#[test]
fn directory_handle_binds_cluster_exact_assignment_and_control_epoch() {
    use legofs_common::namespace::DirectoryHandle;
    let manifest = NamespaceManifest::new([7; 16], 19, &[0, 1]).unwrap();
    let handle = DirectoryHandle::new(&manifest, manifest.root(), 3).unwrap();
    handle.validate(&manifest, 3).unwrap();
    assert!(handle.validate(&manifest, 2).is_err());
    assert!(handle.validate(&manifest, 4).is_err());
    assert!(DirectoryHandle::new(&manifest, manifest.root(), 0).is_err());
    let foreign = NamespaceManifest::new([8; 16], 19, &[0, 1]).unwrap();
    assert!(handle.route(&foreign, b"name").is_err());
    let mut bytes = manifest.encode();
    bytes[56..60].copy_from_slice(&1u32.to_le_bytes());
    reseal(&mut bytes);
    let changed = NamespaceManifest::decode(&bytes).unwrap();
    assert_ne!(changed.fingerprint(), manifest.fingerprint());
    assert!(handle.route(&changed, b"name").is_err());
}

#[test]
fn checksummed_semantic_errors_fail_and_explicit_assignment_is_preserved() {
    let manifest = NamespaceManifest::new([7; 16], 19, &[0, 1]).unwrap();
    for (offset, value) in [
        (8, 2u32),
        (28, 0),
        (32, 2),
        (40, 2),
        (48, 1),
        (52, 0),
        (56, 2),
    ] {
        let mut bad = manifest.encode();
        bad[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
        reseal(&mut bad);
        assert!(
            NamespaceManifest::decode(&bad).is_err(),
            "offset {}",
            offset
        );
    }
    let mut reassigned = manifest.encode();
    reassigned[56..60].copy_from_slice(&1u32.to_le_bytes());
    reseal(&mut reassigned);
    let reopened = NamespaceManifest::decode(&reassigned).unwrap();
    assert_eq!(reopened.bucket_owners()[0], 1);
    assert_eq!(reopened.encode(), reassigned);
}

#[test]
fn racing_initializers_publish_exactly_one_complete_manifest() {
    use std::sync::{Arc, Barrier};
    let dir = std::env::temp_dir().join(format!(
        "legofs-manifest-race-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("namespace.manifest");
    assert!(NamespaceManifest::open(&path).is_err());
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
    let barrier = Arc::new(Barrier::new(2));
    let threads: Vec<_> = [1, 2]
        .iter()
        .map(|id| {
            let manifest = NamespaceManifest::new([*id; 16], 2, &[0, 1]).unwrap();
            let path = path.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                (manifest.create_new(&path), manifest)
            })
        })
        .collect();
    let outcomes: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    let winners: Vec<_> = outcomes
        .iter()
        .filter(|(result, _)| result.is_ok())
        .collect();
    assert_eq!(winners.len(), 1);
    assert_eq!(NamespaceManifest::open(&path).unwrap(), winners[0].1);
    let loser = outcomes.iter().find(|(result, _)| result.is_err()).unwrap();
    assert_eq!(
        loser.0.as_ref().unwrap_err().kind(),
        std::io::ErrorKind::AlreadyExists
    );
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn creating_manifest_never_overwrites_an_existing_namespace() {
    let dir = std::env::temp_dir().join(format!(
        "legofs-manifest-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("namespace.manifest");
    let a = NamespaceManifest::new([1; 16], 2, &[0, 1]).unwrap();
    let b = NamespaceManifest::new([2; 16], 2, &[0, 1]).unwrap();
    a.create_new(&path).unwrap();
    assert!(b.create_new(&path).is_err());
    assert_eq!(NamespaceManifest::open(&path).unwrap(), a);
    std::fs::write(&path, b"old format").unwrap();
    assert!(NamespaceManifest::open(&path).is_err());
    assert!(a.create_new(&path).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), b"old format");
    std::fs::remove_dir_all(dir).unwrap();
}
