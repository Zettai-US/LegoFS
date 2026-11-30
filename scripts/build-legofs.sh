#!/usr/bin/env bash

set -euo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/legofs-env-compat.sh"

usage() {
    cat <<'EOF'
Usage: build-legofs.sh [--help|--print-intercept-backend]

Build the RISC-V LegoFS server, preload library, and benchmark binaries.

Environment:
  JOBS                           Cargo parallel jobs (default: nproc)
  LEGOFS_RISCV_INTERCEPT_BACKEND  libc or syscall
                                 (default: syscall on riscv64, libc otherwise)
  SYSINT_ROOT                    LegoFS-vendored syscall source
  SYSINT_CAPSTONE_MIRROR         persistent pinned Capstone Git mirror
  SYSINT_JOBS                    syscall-intercept build jobs (default: JOBS)
  SYSINT_BUILD_ROOT              syscall-intercept source and build root
  SYSINT_BUILD_DIR               syscall-intercept library directory
  LDFLAGS                        linker flags (default on riscv64: -fuse-ld=bfd)
EOF
}

print_intercept_backend=0
case "${1:-}" in
    "") ;;
    -h|--help)
        usage
        exit 0
        ;;
    --print-intercept-backend)
        print_intercept_backend=1
        ;;
    *)
        usage >&2
        exit 64
        ;;
esac

readonly BUILD_ARCH=$(uname -m)
case "$BUILD_ARCH" in
    riscv64) DEFAULT_INTERCEPT_BACKEND=syscall ;;
    *) DEFAULT_INTERCEPT_BACKEND=libc ;;
esac
readonly DEFAULT_INTERCEPT_BACKEND
INTERCEPT_BACKEND=${LEGOFS_RISCV_INTERCEPT_BACKEND:-$DEFAULT_INTERCEPT_BACKEND}

case "$INTERCEPT_BACKEND" in
    libc|syscall) ;;
    *)
        printf 'invalid LEGOFS_RISCV_INTERCEPT_BACKEND: %s\n' "$INTERCEPT_BACKEND" >&2
        exit 64
        ;;
esac
export LEGOFS_RISCV_INTERCEPT_BACKEND=$INTERCEPT_BACKEND

if (( print_intercept_backend )); then
    printf 'build_arch=%s\n' "$BUILD_ARCH"
    printf 'LEGOFS_RISCV_INTERCEPT_BACKEND=%s\n' "$INTERCEPT_BACKEND"
    exit 0
fi

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
readonly SCRIPT_DIR
readonly REPO=${LEGOFS_ROOT:-$(cd "$SCRIPT_DIR/.." && pwd)}
readonly WORK_ROOT=${LEGOFS_WORK_ROOT:-$REPO/.worktmp/riscv64}
export CARGO_HOME=${CARGO_HOME:-$WORK_ROOT/cargo-home}
export TMPDIR=${TMPDIR:-$WORK_ROOT/tmp}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$REPO/target/riscv64}

readonly SYSINT_ROOT=${SYSINT_ROOT:-$REPO/third_party/syscall-intercept-riscv}
readonly SYSINT_CAPSTONE_MIRROR=${SYSINT_CAPSTONE_MIRROR:-$WORK_ROOT/dependencies/capstone-5.0.6.git}
readonly SYSINT_BUILD_ROOT=${SYSINT_BUILD_ROOT:-$WORK_ROOT/syscall-intercept-riscv}
readonly SYSINT_BUILD_DIR=${SYSINT_BUILD_DIR:-$SYSINT_BUILD_ROOT/build}
LDFLAGS=${LDFLAGS:--fuse-ld=bfd}
export LDFLAGS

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
printf 'build_arch=%s\n' "$BUILD_ARCH"
printf 'jobs=%s\n' "$JOBS"
printf 'intercept_backend=%s\n' "$INTERCEPT_BACKEND"
printf 'ldflags=%s\n' "$LDFLAGS"

cd "$REPO"
feature_args=()
if [[ "$INTERCEPT_BACKEND" == syscall ]]; then
    env \
    SYSINT_ROOT="$SYSINT_ROOT" \
    SYSINT_CAPSTONE_MIRROR="$SYSINT_CAPSTONE_MIRROR" \
    SYSINT_BUILD_ROOT="$SYSINT_BUILD_ROOT" \
    SYSINT_BUILD_DIR="$SYSINT_BUILD_DIR" \
    SYSINT_JOBS=${SYSINT_JOBS:-$JOBS} \
        "$REPO/scripts/build-syscall-intercept-riscv.sh"
    export LIBSYSCALL_INTERCEPT_LIB_DIR=$SYSINT_BUILD_DIR
    feature_args+=(--features legofs-intercept/syscall-intercept-backend)
fi
cargo build \
    --locked \
    --release \
    -j "$JOBS" \
    -p legofs-server \
    -p legofs-intercept \
    -p legofs-bench \
    "${feature_args[@]}"

readonly SERVER_BIN=$CARGO_TARGET_DIR/release/legofs-server
readonly INTERCEPT_SO=$CARGO_TARGET_DIR/release/liblegofs_intercept.so
readonly BENCH_BIN=$CARGO_TARGET_DIR/release/legofs-bench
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
