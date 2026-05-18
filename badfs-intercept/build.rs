fn main() {
    // libsyscall_intercept typically installs into /usr/local/lib (its default
    // CMake prefix). rust-lld does not search there by default, so we add the
    // common install prefixes and let the linker pick whichever is present.
    let extras = [
        std::env::var("LIBSYSCALL_INTERCEPT_LIB_DIR").ok(),
        Some("/usr/local/lib".to_string()),
        Some("/usr/local/lib64".to_string()),
        Some("/opt/syscall_intercept/lib".to_string()),
    ];
    for dir in IntoIterator::into_iter(extras).flatten() {
        if std::path::Path::new(&dir).exists() {
            println!("cargo:rustc-link-search=native={}", dir);
        }
    }
    // Pull pkg-config metadata when available; this is a no-op if not found.
    if let Ok(out) = std::process::Command::new("pkg-config")
        .args(["--libs", "--cflags", "libsyscall_intercept"])
        .output()
    {
        let stdout = String::from_utf8_lossy(&out.stdout);
        for token in stdout.split_whitespace() {
            if let Some(rest) = token.strip_prefix("-L") {
                println!("cargo:rustc-link-search=native={}", rest);
            }
        }
    }
    println!("cargo:rerun-if-env-changed=LIBSYSCALL_INTERCEPT_LIB_DIR");
}
