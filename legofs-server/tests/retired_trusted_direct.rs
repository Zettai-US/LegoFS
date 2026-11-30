use std::ffi::OsString;
use std::net::TcpListener;
use std::os::unix::ffi::OsStringExt;
use std::process::Command;

const TOKEN: &str = "LEGOFS_TRUSTED_DIRECT_FINAL_RETIRED";

#[test]
fn retired_trusted_direct_is_rejected_before_listener_bind() {
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = occupied.local_addr().unwrap().to_string();

    for value in [OsString::from("1"), OsString::from_vec(vec![0xff])] {
        let output = Command::new(env!("CARGO_BIN_EXE_legofs-server"))
            .env("LEGOFS_SERVER_ADDR", &address)
            .env("LEGOFS_BACKEND", "memory")
            .env("LEGOFS_TRUSTED_DIRECT_FINAL", value)
            .output()
            .unwrap();

        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(TOKEN), "stderr={stderr}");
        assert!(stderr.contains("LEGOFS_LIFECYCLE_DIRECT_REQUIRED"));
        assert!(stderr.contains("LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED"));
    }
}

#[test]
fn false_and_unset_retired_config_reach_listener_bind() {
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = occupied.local_addr().unwrap().to_string();

    for value in [None, Some("false")] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_legofs-server"));
        command
            .env("LEGOFS_SERVER_ADDR", &address)
            .env("LEGOFS_BACKEND", "memory");
        match value {
            Some(value) => {
                command.env("LEGOFS_TRUSTED_DIRECT_FINAL", value);
            }
            None => {
                command.env_remove("LEGOFS_TRUSTED_DIRECT_FINAL");
            }
        }
        let output = command.output().unwrap();

        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!stderr.contains(TOKEN), "stderr={stderr}");
        assert!(
            stderr.contains("Address already in use") || stderr.contains("AddrInUse"),
            "server did not reach listener bind: stderr={stderr}"
        );
    }
}
