use std::ffi::OsString;
use std::io::ErrorKind;
use std::net::TcpListener;
use std::os::unix::ffi::OsStringExt;
use std::process::Command;

const TOKEN: &str = "LEGOFS_TRUSTED_DIRECT_FINAL_RETIRED";

#[test]
fn retired_trusted_direct_is_rejected_before_client_connect() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap().to_string();

    for value in [OsString::from("1"), OsString::from_vec(vec![0xff])] {
        let output = Command::new(env!("CARGO_BIN_EXE_legofs-bench"))
            .env("LEGOFS_SERVERS", &address)
            .env("LEGOFS_TRUSTED_DIRECT_FINAL", value)
            .output()
            .unwrap();

        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(TOKEN), "stderr={stderr}");
        assert!(stderr.contains("LEGOFS_LIFECYCLE_DIRECT_REQUIRED"));
        assert!(stderr.contains("LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED"));
        assert!(matches!(listener.accept(), Err(error) if error.kind() == ErrorKind::WouldBlock));
    }
}
