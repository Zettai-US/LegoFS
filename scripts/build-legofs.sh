#!/usr/bin/env bash

set -euo pipefail

usage() {
    cat <<'EOF'
Usage: build-legofs.sh [--help]

Build the Lanxin LegoFS server, preload library, and benchmark binaries.

Environment:
  JOBS                           Cargo parallel jobs (default: nproc)
  BADFS_RISCV_INTERCEPT_BACKEND  libc or syscall (default: libc)
  SYSINT_JOBS                    syscall-intercept build jobs (default: 2)
  SYSINT_BUILD_ROOT              syscall-intercept source and build root
  SYSINT_BUILD_DIR               syscall-intercept library directory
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
INTERCEPT_BACKEND=${BADFS_RISCV_INTERCEPT_BACKEND:-libc}
readonly SYSINT_BUILD_ROOT=${SYSINT_BUILD_ROOT:-/mnt/probe_nvme0n1p4/cxl/build/syscall-intercept-riscv}
readonly SYSINT_BUILD_DIR=${SYSINT_BUILD_DIR:-$SYSINT_BUILD_ROOT/build}

case "$INTERCEPT_BACKEND" in
    libc|syscall) ;;
    *)
        printf 'invalid BADFS_RISCV_INTERCEPT_BACKEND: %s\n' "$INTERCEPT_BACKEND" >&2
        exit 64
        ;;
esac
JOBS=${JOBS:-$(nproc)}
if [[ ! "$JOBS" =~ ^[1-9][0-9]*$ ]]; then
    printf 'invalid JOBS value: %s\n' "$JOBS" >&2
    exit 64
fi

mkdir -p "$CARGO_HOME" "$TMPDIR" "$CARGO_TARGET_DIR"
for path in "$CARGO_HOME" "$TMPDIR" "$CARGO_TARGET_DIR"; do
    [[ -w "$path" ]] || {
        printf 'directory is not writable: %s\n' "$path" >&2
        exit 1
    }
done

printf 'repo=%s\n' "$REPO"
printf 'target=%s\n' "$CARGO_TARGET_DIR"
printf 'jobs=%s\n' "$JOBS"
printf 'intercept_backend=%s\n' "$INTERCEPT_BACKEND"

cd "$REPO"
feature_args=()
if [[ "$INTERCEPT_BACKEND" == syscall ]]; then
    env \
    SYSINT_BUILD_ROOT="$SYSINT_BUILD_ROOT" \
    SYSINT_BUILD_DIR="$SYSINT_BUILD_DIR" \
    SYSINT_JOBS=${SYSINT_JOBS:-2} \
        "$REPO/scripts/build-syscall-intercept-riscv.sh"
    export LIBSYSCALL_INTERCEPT_LIB_DIR=$SYSINT_BUILD_DIR
    feature_args+=(--features badfs-intercept/syscall-intercept-backend)
fi
cargo build \
    --locked \
    --release \
    -j "$JOBS" \
    -p badfs-server \
    -p badfs-intercept \
    -p badfs-bench \
    "${feature_args[@]}"

readonly SERVER_BIN=$CARGO_TARGET_DIR/release/badfs-server
readonly INTERCEPT_SO=$CARGO_TARGET_DIR/release/libbadfs_intercept.so
readonly BENCH_BIN=$CARGO_TARGET_DIR/release/badfs-bench
readonly RELEASE_DIR=$CARGO_TARGET_DIR/release

command -v readelf >/dev/null || {
    printf '%s\n' 'readelf is required to verify the preload backend' >&2
    exit 1
}

uses_syscall_intercept() {
    readelf -d "$INTERCEPT_SO" | grep -Fq '[libsyscall_intercept.so.0]'
}

if [[ "$INTERCEPT_BACKEND" == syscall ]]; then
    uses_syscall_intercept || {
        printf '%s\n' 'built preload does not match requested backend: expected syscall' >&2
        exit 1
    }
    cp -L "$LIBSYSCALL_INTERCEPT_LIB_DIR/libsyscall_intercept.so.0.1.0" \
        "$RELEASE_DIR/libsyscall_intercept.so.0.1.0"
    ln -sfn libsyscall_intercept.so.0.1.0 "$RELEASE_DIR/libsyscall_intercept.so.0"
    ln -sfn libsyscall_intercept.so.0 "$RELEASE_DIR/libsyscall_intercept.so"
else
    if uses_syscall_intercept; then
        printf '%s\n' 'built preload does not match requested backend: expected libc' >&2
        exit 1
    fi
    rm -f "$RELEASE_DIR/libsyscall_intercept.so" \
        "$RELEASE_DIR/libsyscall_intercept.so.0" \
        "$RELEASE_DIR/libsyscall_intercept.so.0.1.0"
fi

file "$SERVER_BIN" "$INTERCEPT_SO" "$BENCH_BIN"
sha256sum "$SERVER_BIN" "$INTERCEPT_SO" "$BENCH_BIN"
if [[ "$INTERCEPT_BACKEND" == syscall ]]; then
    file "$RELEASE_DIR/libsyscall_intercept.so.0.1.0"
    sha256sum "$RELEASE_DIR/libsyscall_intercept.so.0.1.0"
fi
du -sh "$CARGO_TARGET_DIR"
