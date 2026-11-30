use legofs_common::namespace::NamespaceManifest;
use legofs_server::{BackendKind, LegofsServer, ServerConfig};

#[test]
fn legacy_server_rejects_identity_format_before_creating_backend_files() {
    let dir = std::env::temp_dir().join(format!(
        "legofs-namespace-format-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("namespace.manifest");
    NamespaceManifest::new([1; 16], 1, &[0])
        .unwrap()
        .create_new(&path)
        .unwrap();
    let mut cfg = ServerConfig::memory_for_test();
    cfg.backend_kind = BackendKind::Mmap;
    cfg.data_dir = Some(dir.clone());
    for bytes in [
        std::fs::read(&path).unwrap(),
        b"damaged new format".to_vec(),
    ] {
        std::fs::write(&path, &bytes).unwrap();
        let result = std::panic::catch_unwind(|| LegofsServer::new(&cfg));
        assert!(result.is_err());
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
        assert!(!dir.join("blocks").exists());
    }
    std::fs::remove_file(&path).unwrap();
    std::os::unix::fs::symlink(dir.join("absent"), &path).unwrap();
    assert!(std::panic::catch_unwind(|| LegofsServer::new(&cfg)).is_err());
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
    std::fs::remove_dir_all(dir).unwrap();
}
