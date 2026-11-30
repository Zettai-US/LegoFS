#!/usr/bin/env bash

set -euo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/legofs-env-compat.sh"

readonly SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
readonly REPO=$(cd -- "$SCRIPT_DIR/.." && pwd -P)
readonly SOURCE=$REPO/scripts/microbench/legofs_microbench.c

readonly MAX_POOL_DATA_BYTES=$((128 * 1024 * 1024))
readonly MAX_LIVE_BYTES=$((32 * 1024 * 1024))
readonly MAX_FILES=4096
readonly MAX_WORKERS=8
readonly MAX_SAMPLES=65536
readonly MAX_TIMEOUT_SECONDS=10
readonly MAX_DEPTH=16
readonly SMALL_FILE_BYTES=3901
readonly PAGE_BYTES=4096
readonly WINDOW_BYTES=$((1024 * 1024))

usage() {
    cat <<'EOF'
Usage:
  run_legofs_microbench.sh --scenario NAME [OPTIONS]
  run_legofs_microbench.sh --suite [OPTIONS]

Scenarios:
  seq-write     private-file sequential writes
  seq-read      private-file sequential reads
  rand-write    shared-file deterministic random writes
  rand-read     shared-file deterministic random reads
  md-private    private-directory create, close, stat, and unlink
  small-shared  shared-directory 3,901-byte file workflow
  walk          bounded directory-tree traversal

Options:
  --scenario NAME              run one scenario
  --suite                      run every scenario with 1, 2, 4, and 8 workers
  --workers N                  workers for one scenario (default: 1)
  --bytes-per-worker N         data bytes per worker (default: 4194304)
  --transfer-bytes N           override the scenario transfer size
  --operations-per-worker N    random operations per worker (default: 64)
  --files-per-worker N         metadata files per worker (default: 128)
  --depth N                    walk depth (default: 3)
  --fanout N                   walk fanout (default: 2)
  --seed N                     deterministic seed (default: 1)
  --fsync-each                 include fsync in each write operation
  -h, --help                   show this help

Environment:
  CARGO_TARGET_DIR                    release artifact root (default: REPO/target)
  LEGOFS_MICROBENCH_RUN_ROOT           fixed owned run root
  LEGOFS_MICROBENCH_POOL_DATA_BYTES    pool data capacity (default: 128 MiB)
  LEGOFS_MICROBENCH_TIMEOUT_SECONDS    per-scenario timeout (default: 10)
  LEGOFS_MICROBENCH_SERVER_ADDR        loopback server address

Hard limits: 128 MiB pool data, 32 MiB aggregate live data, 4,096 files,
8 workers, 65,536 latency samples, and 10 seconds per scenario. There is no
unsafe override. IO500 is not invoked.
EOF
}

fail() {
    printf 'legofs_microbench=FAIL reason=%s\n' "$*" >&2
    if [[ -n "${SERVER_LOG:-}" && -s "${SERVER_LOG:-}" ]]; then
        tail -n 40 "$SERVER_LOG" >&2 || true
    fi
    exit 1
}

require_uint() {
    local name=$1
    local value=$2

    [[ "$value" =~ ^[0-9]+$ ]] || fail "$name must be a non-negative integer"
}

require_positive() {
    local name=$1
    local value=$2

    require_uint "$name" "$value"
    (( value > 0 )) || fail "$name must be greater than zero"
}

checked_product() {
    local left=$1
    local right=$2
    local limit=$3
    local message=$4

    (( left == 0 || right <= limit / left )) || fail "$message"
    printf '%s\n' "$((left * right))"
}

is_scenario() {
    case "$1" in
        seq-write|seq-read|rand-write|rand-read|md-private|small-shared|walk)
            return 0
            ;;
        *)
            return 1
            ;;
    esac
}

scenario_transfer_bytes() {
    local scenario=$1

    if (( TRANSFER_OVERRIDE > 0 )); then
        printf '%s\n' "$TRANSFER_OVERRIDE"
    elif [[ "$scenario" == rand-write || "$scenario" == rand-read ]]; then
        printf '%s\n' 47008
    else
        printf '%s\n' 2097152
    fi
}

walk_entry_count() {
    local directories=1
    local at_level=1
    local level

    for ((level = 0; level < DEPTH; ++level)); do
        (( FANOUT <= MAX_FILES / at_level )) || fail "file count exceeds 4096"
        at_level=$((at_level * FANOUT))
        (( at_level <= MAX_FILES - directories )) || fail "file count exceeds 4096"
        directories=$((directories + at_level))
    done
    (( directories <= MAX_FILES / 2 )) || fail "file count exceeds 4096"
    printf '%s\n' "$((directories * 2))"
}

check_case_limits() {
    local scenario=$1
    local workers=$2
    local transfer
    local aggregate
    local operations
    local files
    local samples
    local entries

    (( workers >= 1 && workers <= MAX_WORKERS )) ||
        fail "workers must be between 1 and 8"
    transfer=$(scenario_transfer_bytes "$scenario")
    require_positive "transfer bytes" "$transfer"
    (( transfer <= MAX_LIVE_BYTES )) ||
        fail "transfer bytes exceed the 32 MiB live-data limit"

    case "$scenario" in
        seq-write|seq-read)
            (( BYTES_PER_WORKER >= transfer )) ||
                fail "bytes per worker must cover at least one transfer"
            aggregate=$(checked_product "$workers" "$BYTES_PER_WORKER" \
                "$MAX_LIVE_BYTES" \
                "aggregate live data exceeds 33554432 bytes")
            (( aggregate <= MAX_LIVE_BYTES )) ||
                fail "aggregate live data exceeds 33554432 bytes"
            operations=$(((BYTES_PER_WORKER + transfer - 1) / transfer))
            samples=$(checked_product "$workers" "$operations" \
                "$MAX_SAMPLES" "latency sample count exceeds 65536")
            (( samples <= MAX_SAMPLES )) ||
                fail "latency sample count exceeds 65536"
            ;;
        rand-write|rand-read)
            (( BYTES_PER_WORKER >= transfer )) ||
                fail "bytes per worker must cover at least one transfer"
            aggregate=$(checked_product "$workers" "$BYTES_PER_WORKER" \
                "$MAX_LIVE_BYTES" \
                "aggregate live data exceeds 33554432 bytes")
            (( aggregate <= MAX_LIVE_BYTES )) ||
                fail "aggregate live data exceeds 33554432 bytes"
            samples=$(checked_product "$workers" "$OPERATIONS_PER_WORKER" \
                "$MAX_SAMPLES" "latency sample count exceeds 65536")
            (( samples <= MAX_SAMPLES )) ||
                fail "latency sample count exceeds 65536"
            ;;
        md-private)
            files=$(checked_product "$workers" "$FILES_PER_WORKER" \
                "$MAX_FILES" "file count exceeds 4096")
            (( files <= MAX_FILES )) || fail "file count exceeds 4096"
            samples=$(checked_product "$files" 4 "$MAX_SAMPLES" \
                "latency sample count exceeds 65536")
            (( samples <= MAX_SAMPLES )) ||
                fail "latency sample count exceeds 65536"
            ;;
        small-shared)
            files=$(checked_product "$workers" "$FILES_PER_WORKER" \
                "$MAX_FILES" "file count exceeds 4096")
            (( files <= MAX_FILES )) || fail "file count exceeds 4096"
            aggregate=$(checked_product "$files" "$SMALL_FILE_BYTES" \
                "$MAX_LIVE_BYTES" \
                "aggregate live data exceeds 33554432 bytes")
            (( aggregate <= MAX_LIVE_BYTES )) ||
                fail "aggregate live data exceeds 33554432 bytes"
            samples=$(checked_product "$files" 9 "$MAX_SAMPLES" \
                "latency sample count exceeds 65536")
            (( samples <= MAX_SAMPLES )) ||
                fail "latency sample count exceeds 65536"
            ;;
        walk)
            entries=$(walk_entry_count)
            samples=$(checked_product "$workers" "$entries" \
                "$MAX_SAMPLES" "latency sample count exceeds 65536")
            (( samples <= MAX_SAMPLES )) ||
                fail "latency sample count exceeds 65536"
            ;;
    esac
}

MODE=
SCENARIO=
WORKERS=1
BYTES_PER_WORKER=4194304
TRANSFER_OVERRIDE=0
OPERATIONS_PER_WORKER=64
FILES_PER_WORKER=128
DEPTH=3
FANOUT=2
SEED=1
FSYNC_EACH=0

while (($# > 0)); do
    case "$1" in
        --scenario)
            (($# >= 2)) || fail "--scenario requires a value"
            [[ -z "$MODE" ]] || fail "choose either --scenario or --suite"
            MODE=scenario
            SCENARIO=$2
            shift 2
            ;;
        --suite)
            [[ -z "$MODE" ]] || fail "choose either --scenario or --suite"
            MODE=suite
            shift
            ;;
        --workers)
            (($# >= 2)) || fail "--workers requires a value"
            WORKERS=$2
            shift 2
            ;;
        --bytes-per-worker)
            (($# >= 2)) || fail "--bytes-per-worker requires a value"
            BYTES_PER_WORKER=$2
            shift 2
            ;;
        --transfer-bytes)
            (($# >= 2)) || fail "--transfer-bytes requires a value"
            TRANSFER_OVERRIDE=$2
            shift 2
            ;;
        --operations-per-worker)
            (($# >= 2)) || fail "--operations-per-worker requires a value"
            OPERATIONS_PER_WORKER=$2
            shift 2
            ;;
        --files-per-worker)
            (($# >= 2)) || fail "--files-per-worker requires a value"
            FILES_PER_WORKER=$2
            shift 2
            ;;
        --depth)
            (($# >= 2)) || fail "--depth requires a value"
            DEPTH=$2
            shift 2
            ;;
        --fanout)
            (($# >= 2)) || fail "--fanout requires a value"
            FANOUT=$2
            shift 2
            ;;
        --seed)
            (($# >= 2)) || fail "--seed requires a value"
            SEED=$2
            shift 2
            ;;
        --fsync-each)
            FSYNC_EACH=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            fail "unknown option: $1"
            ;;
    esac
done

[[ -n "$MODE" ]] || fail "choose --scenario NAME or --suite"
if [[ "$MODE" == scenario ]]; then
    is_scenario "$SCENARIO" || fail "unknown scenario: $SCENARIO"
else
    (( WORKERS == 1 )) || fail "--workers is not used with --suite"
fi

require_positive "workers" "$WORKERS"
require_positive "bytes per worker" "$BYTES_PER_WORKER"
require_uint "transfer bytes" "$TRANSFER_OVERRIDE"
require_positive "operations per worker" "$OPERATIONS_PER_WORKER"
require_positive "files per worker" "$FILES_PER_WORKER"
require_uint "depth" "$DEPTH"
require_positive "fanout" "$FANOUT"
require_uint "seed" "$SEED"
(( WORKERS <= MAX_WORKERS )) || fail "workers must be between 1 and 8"
(( BYTES_PER_WORKER <= MAX_LIVE_BYTES )) ||
    fail "aggregate live data exceeds 33554432 bytes"
(( OPERATIONS_PER_WORKER <= MAX_SAMPLES )) ||
    fail "latency sample count exceeds 65536"
(( FILES_PER_WORKER <= MAX_FILES )) || fail "file count exceeds 4096"
(( DEPTH <= MAX_DEPTH )) || fail "depth must be between 0 and 16"
(( FANOUT <= MAX_FILES )) || fail "file count exceeds 4096"

TARGET_ROOT=${CARGO_TARGET_DIR:-$REPO/target}
RUN_ROOT=${LEGOFS_MICROBENCH_RUN_ROOT:-$REPO/.worktmp/legofs-microbench}
POOL_DATA_BYTES=${LEGOFS_MICROBENCH_POOL_DATA_BYTES:-$MAX_POOL_DATA_BYTES}
TIMEOUT_SECONDS=${LEGOFS_MICROBENCH_TIMEOUT_SECONDS:-$MAX_TIMEOUT_SECONDS}
SERVER_ADDR=${LEGOFS_MICROBENCH_SERVER_ADDR:-127.0.0.1:3345}

require_positive "pool data capacity" "$POOL_DATA_BYTES"
require_positive "timeout" "$TIMEOUT_SECONDS"
(( POOL_DATA_BYTES <= MAX_POOL_DATA_BYTES )) ||
    fail "pool data capacity exceeds 134217728 bytes"
(( TIMEOUT_SECONDS >= 1 && TIMEOUT_SECONDS <= MAX_TIMEOUT_SECONDS )) ||
    fail "timeout must be between 1 and 10 seconds"
(( POOL_DATA_BYTES % WINDOW_BYTES == 0 )) ||
    fail "pool data capacity must be a whole number of 1 MiB windows"

if [[ "$MODE" == scenario ]]; then
    check_case_limits "$SCENARIO" "$WORKERS"
else
    for scenario in seq-write seq-read rand-write rand-read md-private \
        small-shared walk; do
        for workers in 1 2 4 8; do
            check_case_limits "$scenario" "$workers"
        done
    done
fi

# Everything above is state-free and must reject unsafe requests first.
[[ "$(uname -s)" == Linux ]] || fail "Linux is required"
[[ "$RUN_ROOT" == /* && "$RUN_ROOT" != / ]] ||
    fail "LEGOFS_MICROBENCH_RUN_ROOT must be an absolute non-root path"
[[ "$SERVER_ADDR" =~ ^(127\.0\.0\.1|localhost):([0-9]+)$ ]] ||
    fail "LEGOFS_MICROBENCH_SERVER_ADDR must use a loopback IPv4 address"
readonly SERVER_HOST=${SERVER_ADDR%:*}
readonly SERVER_PORT=${SERVER_ADDR##*:}
(( SERVER_PORT >= 1 && SERVER_PORT <= 65535 )) || fail "invalid server port"

for command in cc fallocate ldd python3 readelf sha256sum timeout; do
    command -v "$command" >/dev/null || fail "required command is missing: $command"
done

readonly SERVER_BIN=$TARGET_ROOT/release/legofs-server
readonly INTERCEPT_SO=$TARGET_ROOT/release/liblegofs_intercept.so
readonly RELEASE_DIR=$TARGET_ROOT/release
[[ -x "$SERVER_BIN" ]] || fail "missing executable server: $SERVER_BIN"
[[ -f "$INTERCEPT_SO" ]] || fail "missing preload library: $INTERCEPT_SO"
[[ -f "$SOURCE" ]] || fail "missing workload source: $SOURCE"

server_machine=$(readelf -h "$SERVER_BIN" | awk -F: '/Machine:/ {gsub(/^[ \t]+/, "", $2); print $2}')
intercept_machine=$(readelf -h "$INTERCEPT_SO" | awk -F: '/Machine:/ {gsub(/^[ \t]+/, "", $2); print $2}')
[[ -n "$server_machine" && "$server_machine" == "$intercept_machine" ]] ||
    fail "server and preload ELF architectures do not agree"
case "$(uname -m)" in
    x86_64) [[ "$server_machine" == *X86-64* ]] || fail "artifacts are not x86-64" ;;
    riscv64) [[ "$server_machine" == *RISC-V* ]] || fail "artifacts are not RISC-V" ;;
    aarch64) [[ "$server_machine" == *AArch64* ]] || fail "artifacts are not AArch64" ;;
    *) fail "unsupported host architecture: $(uname -m)" ;;
esac

INTERCEPT_BACKEND=libc
CLIENT_LIBRARY_ENV=()
if readelf -d "$INTERCEPT_SO" | grep -Fq 'libsyscall_intercept.so.0'; then
    INTERCEPT_BACKEND=syscall
    if [[ -e "$RELEASE_DIR/libsyscall_intercept.so.0" ]]; then
        CLIENT_LIBRARY_ENV+=(
            "LD_LIBRARY_PATH=$RELEASE_DIR${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
        )
    elif ldd "$INTERCEPT_SO" | grep -Fq 'libsyscall_intercept.so.0 => not found'; then
        fail "syscall-intercept companion is not loader-resolvable"
    fi
fi

python3 - "$SERVER_HOST" "$SERVER_PORT" 2>/dev/null <<'PY' ||
import socket
import sys

host, port = sys.argv[1], int(sys.argv[2])
with socket.socket() as probe:
    probe.bind((host, port))
PY
    fail "service port is already in use: $SERVER_ADDR"

readonly WINDOW_BLOCKS=1
readonly MAX_WINDOWS=$((POOL_DATA_BYTES / WINDOW_BYTES))
readonly DESCRIPTOR_COUNT=$((POOL_DATA_BYTES / PAGE_BYTES))
readonly HEADER_BYTES=$(( ((PAGE_BYTES + DESCRIPTOR_COUNT * 32 + PAGE_BYTES - 1) / PAGE_BYTES) * PAGE_BYTES ))
readonly POOL_BYTES=$((HEADER_BYTES + POOL_DATA_BYTES))
readonly RUN_PARENT=$(dirname -- "$RUN_ROOT")
probe_path=$RUN_PARENT
while [[ ! -e "$probe_path" ]]; do
    next_probe=$(dirname -- "$probe_path")
    [[ "$next_probe" != "$probe_path" ]] || break
    probe_path=$next_probe
done
[[ -d "$probe_path" ]] || fail "run-root ancestor is not a directory: $probe_path"
free_kib=$(df -Pk "$probe_path" | awk 'NR == 2 {print $4}')
require_positive "available storage" "$free_kib"
readonly STORAGE_RESERVE_BYTES=$((64 * 1024 * 1024))
(( free_kib * 1024 >= POOL_BYTES + STORAGE_RESERVE_BYTES )) ||
    fail "insufficient space for the bounded pool and 64 MiB reserve"

readonly LOCK_DIR=${RUN_ROOT}.lock
readonly POOL_FILE=$RUN_ROOT/pool.bin
readonly DATA_DIR=$RUN_ROOT/server-data
readonly CLIENT_BIN=$RUN_ROOT/legofs_microbench
readonly SERVER_LOG=$RUN_ROOT/server.log
readonly BASE_PATH=$RUN_ROOT/legofs-mapping
readonly BENCH_ROOT=$BASE_PATH/bench

SERVER_PID=
LOCK_HELD=0
RUN_ROOT_OWNED=0
BENCH_CREATED=0
SETUP_SUDO=false

client_env() {
    env \
        "${CLIENT_LIBRARY_ENV[@]}" \
        LEGOFS_SERVERS="$SERVER_ADDR" \
        LEGOFS_BASE_PATH="$BASE_PATH" \
        RUST_LOG=error \
        LD_PRELOAD="$INTERCEPT_SO" \
        "$@"
}

sudo_client_env() {
    sudo -n env \
        "${CLIENT_LIBRARY_ENV[@]}" \
        LEGOFS_SERVERS="$SERVER_ADDR" \
        LEGOFS_BASE_PATH="$BASE_PATH" \
        RUST_LOG=error \
        LD_PRELOAD="$INTERCEPT_SO" \
        "$@"
}

remove_benchmark_root() {
    if (( ! BENCH_CREATED )); then
        return 0
    fi
    if [[ "$SETUP_SUDO" == true ]]; then
        sudo_client_env rmdir "$BENCH_ROOT"
    else
        client_env rmdir "$BENCH_ROOT"
    fi
    BENCH_CREATED=0
}

stop_server() {
    local attempt

    if [[ -z "$SERVER_PID" ]]; then
        return 0
    fi
    if kill -0 "$SERVER_PID" >/dev/null 2>&1; then
        kill -TERM "$SERVER_PID" >/dev/null 2>&1 || true
        for attempt in $(seq 1 50); do
            kill -0 "$SERVER_PID" >/dev/null 2>&1 || break
            sleep 0.1
        done
        if kill -0 "$SERVER_PID" >/dev/null 2>&1; then
            kill -KILL "$SERVER_PID" >/dev/null 2>&1 || true
        fi
    fi
    wait "$SERVER_PID" >/dev/null 2>&1 || true
    SERVER_PID=
}

cleanup() {
    local rc=$?

    trap - EXIT
    set +e
    remove_benchmark_root >/dev/null 2>&1 || true
    stop_server
    if (( rc != 0 )) && [[ -s "$SERVER_LOG" ]]; then
        printf '%s\n' 'server log tail:' >&2
        tail -n 40 "$SERVER_LOG" >&2 || true
    fi
    if (( RUN_ROOT_OWNED )); then
        rm -rf -- "$RUN_ROOT"
    fi
    if (( LOCK_HELD )); then
        rmdir -- "$LOCK_DIR" >/dev/null 2>&1 || true
    fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

[[ ! -e "$RUN_ROOT" && ! -L "$RUN_ROOT" ]] ||
    fail "refusing existing run root: $RUN_ROOT"
mkdir -p -- "$RUN_PARENT"
mkdir -- "$LOCK_DIR" 2>/dev/null || fail "another microbenchmark owns $LOCK_DIR"
LOCK_HELD=1
mkdir -- "$RUN_ROOT"
RUN_ROOT_OWNED=1
mkdir -- "$DATA_DIR"

cc -std=c11 -O2 -pthread -Wall -Wextra -Werror \
    "$SOURCE" -o "$CLIENT_BIN" -ldl
fallocate -l "$POOL_BYTES" "$POOL_FILE"

LEGOFS_BACKEND=cxl \
LEGOFS_CXL_DEVICE="$POOL_FILE" \
LEGOFS_CXL_POOL_SIZE="$POOL_BYTES" \
LEGOFS_CXL_WINDOW_BLOCKS="$WINDOW_BLOCKS" \
LEGOFS_CXL_MAX_WINDOWS="$MAX_WINDOWS" \
LEGOFS_DATA_DIR="$DATA_DIR" \
LEGOFS_WAL=0 \
LEGOFS_SNAPSHOT_EVERY=1000000000 \
LEGOFS_SNAPSHOT_INTERVAL_SECS=0 \
LEGOFS_SERVER_ADDR="$SERVER_ADDR" \
RUST_LOG=warn,tarpc=error \
"$SERVER_BIN" >"$SERVER_LOG" 2>&1 &
SERVER_PID=$!

ready=0
for _ in $(seq 1 50); do
    kill -0 "$SERVER_PID" >/dev/null 2>&1 || fail "server exited before ready"
    if python3 - "$SERVER_HOST" "$SERVER_PORT" <<'PY'
import socket
import sys

try:
    with socket.create_connection((sys.argv[1], int(sys.argv[2])), timeout=0.2):
        pass
except OSError:
    raise SystemExit(1)
PY
    then
        ready=1
        break
    fi
    sleep 0.1
done
(( ready )) || fail "server did not listen on $SERVER_ADDR"

if client_env mkdir "$BENCH_ROOT" >/dev/null 2>&1; then
    client_env chmod 0777 "$BENCH_ROOT" >/dev/null
else
    command -v sudo >/dev/null || fail "sudo is required to create the LegoFS benchmark directory"
    sudo -n true >/dev/null 2>&1 || fail "passwordless sudo is required for LegoFS directory setup"
    sudo_client_env mkdir "$BENCH_ROOT" >/dev/null
    sudo_client_env chmod 0777 "$BENCH_ROOT" >/dev/null
    SETUP_SUDO=true
fi
BENCH_CREATED=1

server_sha=$(sha256sum "$SERVER_BIN" | awk '{print $1}')
intercept_sha=$(sha256sum "$INTERCEPT_SO" | awk '{print $1}')
python3 - "$(hostname)" "$(uname -m)" "$INTERCEPT_BACKEND" \
    "$POOL_DATA_BYTES" "$POOL_BYTES" "$WINDOW_BLOCKS" "$MAX_WINDOWS" \
    "$TIMEOUT_SECONDS" "$SETUP_SUDO" "$server_sha" "$intercept_sha" <<'PY'
import json
import sys

print(json.dumps({
    "schema": 1,
    "record": "manifest",
    "host": sys.argv[1],
    "architecture": sys.argv[2],
    "interception_backend": sys.argv[3],
    "storage_backend": "cxl-file",
    "real_cxl": False,
    "pool_data_bytes": int(sys.argv[4]),
    "pool_bytes": int(sys.argv[5]),
    "window_blocks": int(sys.argv[6]),
    "max_windows": int(sys.argv[7]),
    "timeout_seconds": int(sys.argv[8]),
    "setup_sudo": sys.argv[9] == "true",
    "server_sha256": sys.argv[10],
    "intercept_sha256": sys.argv[11],
}, separators=(",", ":")))
PY

run_case() {
    local scenario=$1
    local workers=$2
    local transfer
    local arguments

    transfer=$(scenario_transfer_bytes "$scenario")
    arguments=(
        --scenario "$scenario"
        --root "$BENCH_ROOT"
        --workers "$workers"
        --bytes-per-worker "$BYTES_PER_WORKER"
        --transfer-bytes "$transfer"
        --operations-per-worker "$OPERATIONS_PER_WORKER"
        --files-per-worker "$FILES_PER_WORKER"
        --depth "$DEPTH"
        --fanout "$FANOUT"
        --seed "$SEED"
        --require-thread-intercept
    )
    if (( FSYNC_EACH )); then
        arguments+=(--fsync-each)
    fi
    printf 'running scenario=%s workers=%s\n' "$scenario" "$workers" >&2
    timeout --signal=TERM --kill-after=2 "${TIMEOUT_SECONDS}s" \
        env \
        "${CLIENT_LIBRARY_ENV[@]}" \
        LEGOFS_SERVERS="$SERVER_ADDR" \
        LEGOFS_BASE_PATH="$BASE_PATH" \
        RUST_LOG=error \
        LD_PRELOAD="$INTERCEPT_SO" \
        "$CLIENT_BIN" "${arguments[@]}"
}

if [[ "$MODE" == scenario ]]; then
    run_case "$SCENARIO" "$WORKERS"
else
    for scenario in seq-write seq-read rand-write rand-read md-private \
        small-shared walk; do
        for workers in 1 2 4 8; do
            run_case "$scenario" "$workers"
        done
    done
fi

remove_benchmark_root || fail "cannot remove the LegoFS benchmark directory"
pool_usage=$(python3 - "$POOL_FILE" "$WINDOW_BLOCKS" "$MAX_WINDOWS" \
    "$DESCRIPTOR_COUNT" "$HEADER_BYTES" "$POOL_DATA_BYTES" <<'PY'
from pathlib import Path
import struct
import sys

path = Path(sys.argv[1])
expected = tuple(map(int, sys.argv[2:]))
with path.open("rb") as stream:
    raw = stream.read(72)
if len(raw) != 72:
    raise SystemExit(f"pool header is too short: {path}")
values = struct.unpack("<6I6Q", raw)
magic, version, window_blocks, max_windows, page_bytes, descriptor_bytes = values[:6]
descriptor_count, header_bytes, data_bytes, next_descriptor, allocated_pages, live_extents = values[6:]
geometry = (window_blocks, max_windows, descriptor_count, header_bytes, data_bytes)
if magic != 0xBADF5C01 or version != 2:
    raise SystemExit(f"pool is not CXL v2: magic=0x{magic:08x} version={version}")
if page_bytes != 4096 or descriptor_bytes != 32 or geometry != expected:
    raise SystemExit(f"pool geometry mismatch: {geometry} expected={expected}")
if next_descriptor > descriptor_count:
    raise SystemExit("pool descriptor cursor exceeds the descriptor table")
print(allocated_pages, live_extents)
PY
) || fail "cannot validate the CXL v2 pool"
read -r allocated_pages live_extents <<<"$pool_usage"
[[ "$allocated_pages" == 0 && "$live_extents" == 0 ]] ||
    fail "pool did not return to zero: allocated_pages=$allocated_pages live_extents=$live_extents"

stop_server
if grep -Eiq 'panic|pool exhausted|memory allocation failed' "$SERVER_LOG"; then
    fail "server log contains a fatal or pool-exhaustion report"
fi
printf 'cleanup allocated_pages=0 live_extents=0\n' >&2
