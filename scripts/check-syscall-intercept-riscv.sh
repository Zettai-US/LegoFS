#!/usr/bin/env bash

set -euo pipefail

readonly SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
readonly BUILD_SCRIPT=$SCRIPT_DIR/build-syscall-intercept-riscv.sh
readonly PROBE_DIR=$SCRIPT_DIR/syscall-intercept-riscv-tests
readonly BUILD_ROOT=${SYSINT_BUILD_ROOT:-$SCRIPT_DIR/../.worktmp/syscall-intercept-riscv}
readonly SOURCE_COPY=${SYSINT_SOURCE_COPY:-$BUILD_ROOT/source}
readonly BUILD_DIR=${SYSINT_BUILD_DIR:-$BUILD_ROOT/build}
readonly CHECK_ROOT=${SYSINT_CHECK_ROOT:-$BUILD_ROOT/check}
readonly TEST_DIR=$BUILD_DIR/test

SYSINT_JOBS=${SYSINT_JOBS:-2}
SYSINT_TEST_TIMEOUT=${SYSINT_TEST_TIMEOUT:-30}
RISCV_RUNNER=${RISCV_RUNNER:-}

readonly UPSTREAM_TESTS=(
    openat
    read
    write
    statx
    fcntl
    mkdirat
    fork
    clone
)

usage() {
    cat <<'EOF'
Usage: check-syscall-intercept-riscv.sh [--help]

Run the pinned RISC-V syscall-intercept conformance suite.

Environment:
  SYSINT_BUILD_ROOT    Existing build root from build-syscall-intercept-riscv.sh
  SYSINT_JOBS          Build jobs (default: 2)
  SYSINT_TEST_TIMEOUT  Seconds allowed per test (default: 30)
  RISCV_CC             RISC-V C compiler
  RISCV_RUNNER         native or qemu (default chosen from host architecture)
  QEMU_RISCV_BINARY    qemu-user binary (default: qemu-riscv64)
  QEMU_RISCV_PREFIX    qemu-user sysroot (default: /usr/riscv64-linux-gnu)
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

fail() {
    printf 'syscall_intercept_check=FAIL reason=%s\n' "$*" >&2
    exit 1
}

resolve_tool() {
    local name=$1
    command -v "$name" 2>/dev/null || fail "missing tool: $name"
}

[[ "$SYSINT_JOBS" =~ ^[1-9][0-9]*$ ]] || fail "invalid SYSINT_JOBS: $SYSINT_JOBS"
[[ "$SYSINT_TEST_TIMEOUT" =~ ^[1-9][0-9]*$ ]] ||
    fail "invalid SYSINT_TEST_TIMEOUT: $SYSINT_TEST_TIMEOUT"

if [[ -z "$RISCV_RUNNER" ]]; then
    if [[ "$(uname -m)" == riscv64 ]]; then
        RISCV_RUNNER=native
    else
        RISCV_RUNNER=qemu
    fi
fi
case "$RISCV_RUNNER" in
    native|qemu) ;;
    *) fail "RISCV_RUNNER must be native or qemu: $RISCV_RUNNER" ;;
esac

if [[ -z "${RISCV_CC:-}" ]]; then
    if [[ "$RISCV_RUNNER" == native ]]; then
        RISCV_CC=$(resolve_tool cc)
    else
        RISCV_CC=$(resolve_tool riscv64-linux-gnu-gcc)
    fi
fi
[[ -x "$RISCV_CC" ]] || RISCV_CC=$(resolve_tool "$RISCV_CC")

readonly TIMEOUT_BIN=$(resolve_tool timeout)
readonly CMAKE_BIN=$(resolve_tool cmake)
QEMU_RISCV_BINARY=${QEMU_RISCV_BINARY:-qemu-riscv64}
QEMU_RISCV_PREFIX=${QEMU_RISCV_PREFIX:-/usr/riscv64-linux-gnu}
if [[ "$RISCV_RUNNER" == qemu ]]; then
    QEMU_RISCV_BINARY=$(resolve_tool "$QEMU_RISCV_BINARY")
    [[ -d "$QEMU_RISCV_PREFIX" ]] || fail "missing QEMU sysroot: $QEMU_RISCV_PREFIX"
fi

[[ -d "$SOURCE_COPY" ]] || fail "missing prepared source: $SOURCE_COPY"
[[ -s "$BUILD_DIR/libsyscall_intercept.so.0.1.0" ]] ||
    fail "missing built library under $BUILD_DIR"

SYSINT_BUILD_ROOT="$BUILD_ROOT" \
RISCV_CC="$RISCV_CC" \
    "$BUILD_SCRIPT" --verify-only

CC="$RISCV_CC" "$CMAKE_BIN" -S "$SOURCE_COPY" -B "$BUILD_DIR" \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_SYSTEM_NAME=Linux \
    -DCMAKE_SYSTEM_PROCESSOR=riscv64 \
    -DCMAKE_C_COMPILER="$RISCV_CC" \
    -DBUILD_TESTS=ON \
    -DBUILD_EXAMPLES=OFF \
    -DSTATIC_CAPSTONE=ON \
    -DTREAT_WARNINGS_AS_ERRORS=OFF

targets=(syscall_intercept_shared)
for test_name in "${UPSTREAM_TESTS[@]}"; do
    targets+=("intercept_sys_$test_name" "${test_name}_test")
done
"$CMAKE_BIN" --build "$BUILD_DIR" -j "$SYSINT_JOBS" --target "${targets[@]}"

rm -rf -- "$CHECK_ROOT"
mkdir -p "$CHECK_ROOT/probe" "$CHECK_ROOT/runs"

"$RISCV_CC" -O2 -Wall -Wextra -fPIC -shared \
    "$PROBE_DIR/abi_probe_hook.c" \
    -I"$SOURCE_COPY/include" -L"$BUILD_DIR" -lsyscall_intercept \
    -o "$CHECK_ROOT/probe/libabi_probe_hook.so"
"$RISCV_CC" -O2 -Wall -Wextra "$PROBE_DIR/abi_probe.c" -ldl \
    -o "$CHECK_ROOT/probe/abi_probe"

run_program() {
    local preload=$1
    local program=$2
    local run_dir=$3
    local library_path=$BUILD_DIR:$TEST_DIR:$CHECK_ROOT/probe
    mkdir -p "$run_dir"
    if [[ "$RISCV_RUNNER" == native ]]; then
        (
            cd "$run_dir"
            "$TIMEOUT_BIN" --signal=TERM --kill-after=5s "${SYSINT_TEST_TIMEOUT}s" \
                env LD_LIBRARY_PATH="$library_path" LD_PRELOAD="$preload" "$program"
        )
    else
        (
            cd "$run_dir"
            "$TIMEOUT_BIN" --signal=TERM --kill-after=5s "${SYSINT_TEST_TIMEOUT}s" \
                "$QEMU_RISCV_BINARY" -L "$QEMU_RISCV_PREFIX" \
                -E "LD_LIBRARY_PATH=$library_path" -E "LD_PRELOAD=$preload" \
                "$program"
        )
    fi
}

for test_name in "${UPSTREAM_TESTS[@]}"; do
    run_dir=$CHECK_ROOT/runs/$test_name
    run_program \
        "$TEST_DIR/libintercept_sys_${test_name}.so" \
        "$TEST_DIR/${test_name}_test" \
        "$run_dir" || fail "upstream test failed: $test_name"
    if [[ "$test_name" == mkdirat ]]; then
        [[ -f "$run_dir/testdir/testdirfile.txt" ]] ||
            fail "mkdirat hook did not create the redirected file"
        [[ ! -e "$run_dir/wrongdir" ]] ||
            fail "mkdirat hook left the original directory behind"
        printf '%s\n' 'mkdirat_hook=PASS'
    fi
    printf 'test=%s rc=0\n' "$test_name"
done

run_program \
    "$CHECK_ROOT/probe/libabi_probe_hook.so" \
    "$CHECK_ROOT/probe/abi_probe" \
    "$CHECK_ROOT/runs/abi-probe" || fail "ABI probe failed"
printf '%s\n' 'abi_probe=PASS'
printf 'runner=%s\n' "$RISCV_RUNNER"
printf '%s\n' 'syscall_intercept_check=PASS'
