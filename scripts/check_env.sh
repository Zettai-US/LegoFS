#!/usr/bin/env bash

set -euo pipefail

usage() {
    cat <<'EOF'
Usage: check_env.sh [--help]

Check the Lanxin LegoFS host, source tree, build artifacts, resources, and
service port without starting a server or changing data.
EOF
}

case "${1:-}" in
    "") ;;
    -h|--help)
        usage
        exit 0
        ;;
    *)
        usage >&2
        exit 64
        ;;
esac

export PATH=/home/ubuntu/.cargo/bin:$PATH
export RUSTUP_HOME=/home/ubuntu/.rustup
export CARGO_HOME=/mnt/probe_nvme0n1p4/cxl/cargo-home
export TMPDIR=/mnt/probe_nvme0n1p4/cxl/tmp
export CARGO_TARGET_DIR=/mnt/probe_nvme0n1p4/cxl/build/legofs-riscv64

readonly REPO=/mnt/probe_nvme0n1p4/cxl/ref-repo/LegoFS
readonly DATA_ROOT=/mnt/probe_nvme0n1p4
readonly RUN_ROOT=/mnt/probe_nvme0n1p4/cxl/.worktmp/legofs-basic-check
readonly SERVER_ADDR=127.0.0.1:3345
readonly SERVER_BIN=$CARGO_TARGET_DIR/release/badfs-server
readonly INTERCEPT_SO=$CARGO_TARGET_DIR/release/libbadfs_intercept.so
readonly BENCH_BIN=$CARGO_TARGET_DIR/release/badfs-bench
readonly RELEASE_DIR=$CARGO_TARGET_DIR/release

fail() {
    printf 'check_env=FAIL reason=%s\n' "$*" >&2
    exit 1
}

[[ "$(uname -m)" == riscv64 ]] || fail "expected riscv64, got $(uname -m)"
[[ -d "$REPO/.git" ]] || fail "missing repository: $REPO"
[[ -f "$REPO/Cargo.lock" ]] || fail "missing Cargo.lock"
command -v cargo >/dev/null || fail "cargo is not available"
command -v rustc >/dev/null || fail "rustc is not available"
command -v readelf >/dev/null || fail "readelf is not available"

for artifact in "$SERVER_BIN" "$INTERCEPT_SO" "$BENCH_BIN"; do
    [[ -f "$artifact" ]] || fail "missing artifact: $artifact"
    file "$artifact" | grep -q 'RISC-V' || fail "artifact is not RISC-V: $artifact"
done
[[ -x "$SERVER_BIN" ]] || fail "server is not executable"
[[ -x "$BENCH_BIN" ]] || fail "benchmark is not executable"

INTERCEPT_BACKEND=libc
if readelf -d "$INTERCEPT_SO" | grep -q 'libsyscall_intercept.so.0'; then
    INTERCEPT_BACKEND=syscall
    readonly SYSINT_SONAME="$RELEASE_DIR/libsyscall_intercept.so.0"
    readonly SYSINT_SO="$RELEASE_DIR/libsyscall_intercept.so.0.1.0"
    [[ -e "$SYSINT_SONAME" ]] || fail "missing syscall-intercept loader name: $SYSINT_SONAME"
    [[ -f "$SYSINT_SO" ]] || fail "missing syscall-intercept companion: $SYSINT_SO"
    file "$SYSINT_SO" | grep -q 'RISC-V' ||
        fail "syscall-intercept companion is not RISC-V: $SYSINT_SO"
fi

if pgrep -af 'badfs-server|io500|mpirun|orted|prted' >/dev/null; then
    pgrep -af 'badfs-server|io500|mpirun|orted|prted' >&2 || true
    fail "LegoFS or benchmark process is already running"
fi

if command -v ss >/dev/null && ss -H -ltn 2>/dev/null | awk '{print $4}' | grep -Eq ':3345$'; then
    fail "service port is already in use: $SERVER_ADDR"
fi

readonly MEM_AVAILABLE_KB=$(awk '/^MemAvailable:/ {print $2}' /proc/meminfo)
readonly DATA_AVAILABLE_KB=$(df -Pk "$DATA_ROOT" | awk 'NR == 2 {print $4}')
(( MEM_AVAILABLE_KB > 64 * 1024 )) || fail "less than 64 MiB memory is available"
(( DATA_AVAILABLE_KB > 256 * 1024 )) || fail "less than 256 MiB data-disk space is available"

printf 'host=%s\n' "$(hostname)"
printf 'arch=%s\n' "$(uname -m)"
printf 'cpus=%s\n' "$(nproc)"
printf 'cargo=%s\n' "$(cargo --version)"
printf 'rustc=%s\n' "$(rustc --version)"
printf 'repo=%s\n' "$REPO"
printf 'commit=%s\n' "$(git -C "$REPO" rev-parse HEAD)"
printf 'target=%s\n' "$CARGO_TARGET_DIR"
printf 'intercept_backend=%s\n' "$INTERCEPT_BACKEND"
printf 'run_root=%s\n' "$RUN_ROOT"
printf 'mem_available_mib=%s\n' "$((MEM_AVAILABLE_KB / 1024))"
printf 'data_available_mib=%s\n' "$((DATA_AVAILABLE_KB / 1024))"
printf '%s\n' 'artifacts:'
file "$SERVER_BIN" "$INTERCEPT_SO" "$BENCH_BIN"
printf '%s\n' 'source_status:'
git -C "$REPO" status --short
printf '%s\n' 'filesystems:'
df -h / "$DATA_ROOT"
printf '%s\n' 'check_env=PASS'
