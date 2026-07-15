use std::env;
use std::path::Path;

fn add_link_search(dir: &str) {
    if Path::new(dir).exists() {
        println!("cargo:rustc-link-search=native={dir}");
    }
}

fn main() {
    println!("cargo:rerun-if-env-changed=LIBSYSCALL_INTERCEPT_LIB_DIR");
    println!("cargo:rerun-if-env-changed=CARGO_FEATURE_SYSCALL_INTERCEPT_BACKEND");

    let target_arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_default();
    let riscv_feature = env::var_os("CARGO_FEATURE_SYSCALL_INTERCEPT_BACKEND").is_some();

    if target_arch == "riscv64" && riscv_feature {
        let dir = env::var("LIBSYSCALL_INTERCEPT_LIB_DIR").expect(
            "LIBSYSCALL_INTERCEPT_LIB_DIR is required for the RISC-V \
             syscall-intercept-backend feature",
        );
        let shared = Path::new(&dir).join("libsyscall_intercept.so");
        let static_library = Path::new(&dir).join("libsyscall_intercept.a");
        if !shared.is_file() && !static_library.is_file() {
            panic!(
                "LIBSYSCALL_INTERCEPT_LIB_DIR has no linkable \
                 libsyscall_intercept.so or .a: {}",
                dir
            );
        }
        add_link_search(&dir);
        return;
    }

    if target_arch != "x86" && target_arch != "x86_64" {
        return;
    }

    for dir in IntoIterator::into_iter([
        env::var("LIBSYSCALL_INTERCEPT_LIB_DIR").ok(),
        Some("/usr/local/lib".to_string()),
        Some("/usr/local/lib64".to_string()),
        Some("/opt/syscall_intercept/lib".to_string()),
    ])
    .flatten()
    {
        add_link_search(&dir);
    }

    if let Ok(out) = std::process::Command::new("pkg-config")
        .args(["--libs", "--cflags", "libsyscall_intercept"])
        .output()
    {
        if out.status.success() {
            for token in String::from_utf8_lossy(&out.stdout).split_whitespace() {
                if let Some(dir) = token.strip_prefix("-L") {
                    add_link_search(dir);
                }
            }
        }
    }
}
