use legofs_common::{
    backend::{BlockBackend, InMemoryBackend},
    error::Error,
    metadata::metadata::Metadata,
    namespace::{
        InodeUpdate, NamespaceBatch, NamespaceInode, NamespaceJournal, NamespaceLifecycleStorage,
        NamespaceManifest,
    },
    serving_transport::internal::FileId,
};
use std::{io, path::PathBuf, sync::Arc};
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "namespace-lifecycle-{}-{}",
            std::process::id(),
            rand::random::<u64>()
        ));
        std::fs::create_dir(&p).unwrap();
        Self(p)
    }
    fn storage(&self) -> PathBuf {
        self.0.join("data")
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}
fn manifest() -> NamespaceManifest {
    NamespaceManifest::new([1; 16], 3, &[0, 1]).unwrap()
}
fn backend() -> io::Result<Arc<dyn BlockBackend>> {
    Ok(Arc::new(InMemoryBackend::new()))
}
fn forbidden_backend() -> io::Result<Arc<dyn BlockBackend>> {
    panic!("backend opened before validation")
}
fn file() -> FileId {
    FileId {
        home_authority: 1,
        home_generation: 3,
        local_ino: 7,
    }
}
fn open(t: &Temp) -> NamespaceLifecycleStorage {
    NamespaceLifecycleStorage::open(&t.storage(), manifest(), 1, [7; 32], 32, backend).unwrap()
}
fn journal(t: &Temp) -> NamespaceJournal {
    let mut journal =
        NamespaceJournal::create_new(&t.0.join("namespace.wal"), manifest(), 1).unwrap();
    let mut metadata = Metadata::new_file(0o600, 1, 1, 0);
    metadata.ino = 7;
    metadata.home_authority = Some(1);
    metadata.home_generation = 3;
    journal
        .append(&NamespaceBatch {
            control: None,
            truncate: None,
            dentries: vec![],
            inodes: vec![InodeUpdate {
                file: file(),
                expected_version: None,
                after: Some(NamespaceInode {
                    metadata,
                    parent: None,
                    control_epoch: 1,
                    symlink_target: None,
                }),
            }],
        })
        .unwrap();
    journal
}
#[test]
fn identity_mismatch_never_opens_backend_or_repairs_wal() {
    let t = Temp::new();
    NamespaceLifecycleStorage::format_new(&t.storage(), &manifest(), 1, [7; 32]).unwrap();
    let wal = t.storage().join("state.wal");
    std::fs::write(&wal, b"incomplete").unwrap();
    for (m, a) in [
        (NamespaceManifest::new([2; 16], 3, &[0, 1]).unwrap(), 1),
        (NamespaceManifest::new([1; 16], 4, &[0, 1]).unwrap(), 1),
        (manifest(), 0),
    ] {
        assert!(NamespaceLifecycleStorage::open(
            &t.storage(),
            m,
            a,
            [7; 32],
            32,
            forbidden_backend
        )
        .is_err());
        assert_eq!(std::fs::read(&wal).unwrap(), b"incomplete");
    }
}
#[test]
fn owns_directory_until_store_drop_and_pins_renames() {
    let t = Temp::new();
    NamespaceLifecycleStorage::format_new(&t.storage(), &manifest(), 1, [7; 32]).unwrap();
    let s = open(&t);
    assert!(NamespaceLifecycleStorage::open(
        &t.storage(),
        manifest(),
        1,
        [7; 32],
        32,
        forbidden_backend
    )
    .is_err());
    let moved = t.0.join("moved");
    std::fs::rename(t.storage(), &moved).unwrap();
    assert!(
        NamespaceLifecycleStorage::open(&moved, manifest(), 1, [7; 32], 32, forbidden_backend)
            .is_err()
    );
    let j = journal(&t);
    s.materialize(&j, file()).unwrap();
    assert!(s.file_info(file()).unwrap().exists);
    drop(s);
    drop(NamespaceLifecycleStorage::open(&moved, manifest(), 1, [7; 32], 32, backend).unwrap());
}
#[test]
fn accepted_inode_materializes_without_name_and_survives_recovery_reconciliation() {
    let t = Temp::new();
    NamespaceLifecycleStorage::format_new(&t.storage(), &manifest(), 1, [7; 32]).unwrap();
    let j = journal(&t);
    let s = open(&t);
    let wal_before = std::fs::read(t.storage().join("state.wal")).unwrap();
    s.materialize(&j, file()).unwrap();
    assert_eq!(
        std::fs::read(t.storage().join("state.wal")).unwrap(),
        wal_before
    );
    s.materialize(&j, file()).unwrap();
    assert_eq!(s.file_info(file()).unwrap().name, "inode:1:3:7");
    for bad in [
        FileId {
            home_authority: 0,
            ..file()
        },
        FileId {
            home_generation: 4,
            ..file()
        },
        FileId {
            local_ino: u64::MAX,
            ..file()
        },
        FileId {
            local_ino: 1u64 << 63,
            ..file()
        },
        FileId {
            local_ino: 0,
            ..file()
        },
    ] {
        assert_eq!(s.file_info(bad).unwrap_err(), Error::Invalid);
        assert_eq!(s.materialize(&j, bad), Err(Error::Invalid));
    }
    assert_eq!(
        s.materialize(
            &j,
            FileId {
                local_ino: 8,
                ..file()
            }
        ),
        Err(Error::NotFound)
    );
    drop(s);
    let s = open(&t);
    s.materialize(&j, file()).unwrap();
    assert!(s.file_info(file()).unwrap().exists);
}
#[test]
fn absent_partial_and_linked_identity_reject_before_backend() {
    for kind in 0..4 {
        let t = Temp::new();
        std::fs::create_dir(t.storage()).unwrap();
        let marker = t.storage().join("identity");
        match kind {
            1 => std::fs::write(&marker, b"LGNL").unwrap(),
            2 => {
                std::fs::write(t.0.join("other"), b"x").unwrap();
                std::os::unix::fs::symlink(t.0.join("other"), &marker).unwrap();
            }
            3 => std::fs::create_dir(&marker).unwrap(),
            _ => (),
        }
        assert!(NamespaceLifecycleStorage::open(
            &t.storage(),
            manifest(),
            1,
            [7; 32],
            32,
            forbidden_backend
        )
        .is_err());
        assert!(
            NamespaceLifecycleStorage::format_new(&t.storage(), &manifest(), 1, [7; 32]).is_err()
        );
    }
}
#[test]
fn linked_state_or_directory_reject_before_backend() {
    let t = Temp::new();
    NamespaceLifecycleStorage::format_new(&t.storage(), &manifest(), 1, [7; 32]).unwrap();
    let alias = t.0.join("alias");
    std::os::unix::fs::symlink(t.storage(), &alias).unwrap();
    assert!(
        NamespaceLifecycleStorage::open(&alias, manifest(), 1, [7; 32], 32, forbidden_backend)
            .is_err()
    );
    let target = t.0.join("outside");
    std::fs::write(&target, b"preserve").unwrap();
    for name in ["state", "state.wal", "trace.jsonl"] {
        let link = t.storage().join(name);
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert!(NamespaceLifecycleStorage::open(
            &t.storage(),
            manifest(),
            1,
            [7; 32],
            32,
            forbidden_backend
        )
        .is_err());
        assert_eq!(std::fs::read(&target).unwrap(), b"preserve");
        std::fs::remove_file(link).unwrap();
    }
}

#[test]
fn hardlinked_state_cannot_bypass_directory_ownership() {
    let t = Temp::new();
    NamespaceLifecycleStorage::format_new(&t.storage(), &manifest(), 1, [7; 32]).unwrap();
    let target = t.0.join("outside");
    std::fs::write(&target, b"preserve").unwrap();
    std::fs::hard_link(&target, t.storage().join("state.wal")).unwrap();
    assert!(NamespaceLifecycleStorage::open(
        &t.storage(),
        manifest(),
        1,
        [7; 32],
        32,
        forbidden_backend
    )
    .is_err());
    assert_eq!(std::fs::read(target).unwrap(), b"preserve");
}

#[test]
fn foreign_journal_cannot_materialize_matching_local_number() {
    let t = Temp::new();
    NamespaceLifecycleStorage::format_new(&t.storage(), &manifest(), 1, [7; 32]).unwrap();
    let foreign = NamespaceManifest::new([2; 16], 3, &[0, 1]).unwrap();
    let j = NamespaceJournal::create_new(&t.0.join("foreign.wal"), foreign, 1).unwrap();
    let s = open(&t);
    assert_eq!(s.materialize(&j, file()), Err(Error::Invalid));
    assert_eq!(s.file_info(file()).unwrap_err(), Error::NotFound);
}

#[test]
fn nonregular_inode_is_not_a_data_file() {
    let t = Temp::new();
    NamespaceLifecycleStorage::format_new(&t.storage(), &manifest(), 1, [7; 32]).unwrap();
    let mut j = journal(&t);
    let mut inode = j
        .state()
        .unwrap()
        .inode(file())
        .unwrap()
        .unwrap()
        .value
        .clone();
    let special = FileId {
        local_ino: 8,
        ..file()
    };
    inode.metadata.ino = 8;
    inode.metadata.mode = libc::S_IFIFO | 0o600;
    j.append(&NamespaceBatch {
        control: None,
        truncate: None,
        dentries: vec![],
        inodes: vec![InodeUpdate {
            file: special,
            expected_version: None,
            after: Some(inode),
        }],
    })
    .unwrap();
    let s = open(&t);
    assert_eq!(s.materialize(&j, special), Err(Error::Invalid));
    assert_eq!(s.file_info(special).unwrap_err(), Error::NotFound);
}

#[test]
fn pool_binding_and_prepared_ownership_precede_recovery() {
    let t = Temp::new();
    NamespaceLifecycleStorage::format_new(&t.storage(), &manifest(), 1, [7; 32]).unwrap();
    assert!(NamespaceLifecycleStorage::open(
        &t.storage(),
        manifest(),
        1,
        [8; 32],
        32,
        forbidden_backend
    )
    .is_err());
    let prepared =
        NamespaceLifecycleStorage::prepare(&t.storage(), manifest(), 1, [7; 32], 32).unwrap();
    assert!(!t.storage().join("state.wal").exists());
    assert!(NamespaceLifecycleStorage::open(
        &t.storage(),
        manifest(),
        1,
        [7; 32],
        32,
        forbidden_backend
    )
    .is_err());
    drop(prepared);
    assert!(!t.storage().join("state.wal").exists());
    drop(open(&t));
}
