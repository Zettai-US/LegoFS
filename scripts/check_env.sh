#!/usr/bin/env bash

set -euo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/legofs-env-compat.sh"

usage() {
    cat <<'EOF'
Usage: check_env.sh [--help]

Check the RISC-V LegoFS host, source tree, build artifacts, resources, and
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

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
readonly SCRIPT_DIR
readonly REPO=${LEGOFS_ROOT:-$(cd "$SCRIPT_DIR/.." && pwd)}
readonly WORK_ROOT=${LEGOFS_WORK_ROOT:-$REPO/.worktmp/riscv64}
export CARGO_HOME=${CARGO_HOME:-$WORK_ROOT/cargo-home}
export TMPDIR=${TMPDIR:-$WORK_ROOT/tmp}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$REPO/target/riscv64}

readonly DATA_ROOT=${LEGOFS_DATA_ROOT:-$WORK_ROOT}
readonly RUN_ROOT=${LEGOFS_RUN_ROOT:-$WORK_ROOT/legofs-basic-check}
readonly SERVER_ADDR=127.0.0.1:3345
readonly SERVER_BIN=$CARGO_TARGET_DIR/release/legofs-server
readonly INTERCEPT_SO=$CARGO_TARGET_DIR/release/liblegofs_intercept.so
readonly BENCH_BIN=$CARGO_TARGET_DIR/release/legofs-bench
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

for process_name in legofs-server io500 mpirun orted prted; do
    if process_pids=$(pgrep -x "$process_name"); then
        process_pids=${process_pids//$'\n'/,}
        printf 'busy_process=%s pids=%s\n' \
            "$process_name" "$process_pids" >&2
        fail "LegoFS or benchmark process is already running"
    fi
done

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
