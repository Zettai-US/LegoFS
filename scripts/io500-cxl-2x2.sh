#!/usr/bin/env bash
#
# IO500 on local CXL, 2 servers + 2 clients, all four processes sharing the
# CXL fabric.
#
#   server A  ←mmap→  /tmp/badfs-cxl/poolA.bin  ←mmap→  client 1 (rank 0)
#   server B  ←mmap→  /tmp/badfs-cxl/poolB.bin  ←mmap→  client 2 (rank 1)
#
# Both clients see both servers (BADFS_SERVERS) and both pools (each server
# advertises its device_path in FabricSession; the client mmaps both for the
# one-sided fast path).
#
# Usage:
#   scripts/io500-cxl-2x2.sh [io500-config.ini]
# Defaults to a small debug config.
#
# Environment overrides:
#   IO500_DIR             path to a built io500 checkout (default /tmp/io500-src)
#   BADFS_POOL_SIZE       per-server CXL pool, in bytes  (default: derived)
#   BADFS_WINDOW_BLOCKS   blocks per window              (default 64)
#   BADFS_MAX_WINDOWS     windows per pool               (default 64)
#   BADFS_BASE_PATH       intercept prefix               (default /badfs)
#   IO500_NP              MPI ranks (clients)            (default 2)
#   MIMI                  set to 1 for memory backend (skip CXL pool setup)
#   HWLOC_COMPONENTS      hwloc components for MPI       (default -opencl)
#   IO500_SCC             generate SCC-valid config      (default TRUE)
#   IO500_STONEWALL       write phase runtime seconds    (default 30 if SCC else 300)

set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
IO500_DIR=${IO500_DIR:-/tmp/io500-src}
BADFS_WINDOW_BLOCKS=${BADFS_WINDOW_BLOCKS:-64}
BADFS_MAX_WINDOWS=${BADFS_MAX_WINDOWS:-64}
BADFS_CXL_HEADER_BYTES=$(( ((24 + (4 + 4 * BADFS_WINDOW_BLOCKS) * BADFS_MAX_WINDOWS + 4095) / 4096) * 4096 ))
BADFS_DEFAULT_POOL_SIZE=$((BADFS_CXL_HEADER_BYTES + BADFS_WINDOW_BLOCKS * BADFS_MAX_WINDOWS * 1024 * 1024))
BADFS_POOL_SIZE=${BADFS_POOL_SIZE:-$BADFS_DEFAULT_POOL_SIZE}
BADFS_BASE_PATH=${BADFS_BASE_PATH:-/badfs}
IO500_NP=${IO500_NP:-2}
HWLOC_COMPONENTS=${HWLOC_COMPONENTS:--opencl}
IO500_SCC=${IO500_SCC:-TRUE}
case "${IO500_SCC,,}" in
    1|true|yes|on) IO500_SCC_INI=TRUE ;;
    0|false|no|off) IO500_SCC_INI=FALSE ;;
    *) echo "invalid IO500_SCC=$IO500_SCC (use TRUE or FALSE)"; exit 1 ;;
esac
if [[ -z "${IO500_STONEWALL+x}" ]]; then
    if [[ "$IO500_SCC_INI" == "TRUE" ]]; then
        IO500_STONEWALL=30
    else
        IO500_STONEWALL=300
    fi
fi
CONFIG=${1:-"$ROOT/scripts/io500-cxl-2x2.ini"}

PORT_A=3345
PORT_B=3346
RUN_DIR=$(mktemp -d /tmp/badfs-io500-XXXXXX)
DATA_DIR_A=$RUN_DIR/server-a
DATA_DIR_B=$RUN_DIR/server-b
POOL_A=$RUN_DIR/poolA.bin
POOL_B=$RUN_DIR/poolB.bin
LOG_A=$RUN_DIR/server-a.log
LOG_B=$RUN_DIR/server-b.log
RESULTS=$RUN_DIR/io500-results

mkdir -p "$DATA_DIR_A" "$DATA_DIR_B" "$RESULTS"
[[ -x "$IO500_DIR/io500" ]] || { echo "missing executable $IO500_DIR/io500 (set IO500_DIR to a built IO500 checkout)"; exit 1; }

cleanup() {
    set +e
    if [[ -n "${PID_A:-}" ]]; then kill "$PID_A" 2>/dev/null; fi
    if [[ -n "${PID_B:-}" ]]; then kill "$PID_B" 2>/dev/null; fi
    wait "${PID_A:-}" "${PID_B:-}" 2>/dev/null
}
trap cleanup EXIT

echo "==> Building badfs (release)"
(cd "$ROOT" && cargo build --release -p badfs-server -p badfs-intercept -p badfs-bench >/dev/null)

INTERCEPT_SO=$ROOT/target/release/libbadfs_intercept.so
SERVER_BIN=$ROOT/target/release/badfs-server
[[ -f "$INTERCEPT_SO" ]] || { echo "missing $INTERCEPT_SO"; exit 1; }
[[ -f "$SERVER_BIN"   ]] || { echo "missing $SERVER_BIN";   exit 1; }

if [[ "${MIMI:-0}" == "1" ]]; then
    echo "==> Using memory backend (MIMI=1), skipping CXL pool allocation"
else
    echo "==> Allocating CXL pools ($((BADFS_POOL_SIZE/1024/1024)) MiB each)"
    fallocate -l "$BADFS_POOL_SIZE" "$POOL_A"
    fallocate -l "$BADFS_POOL_SIZE" "$POOL_B"
fi

start_server() {
    local label=$1 port=$2 pool=$3 data_dir=$4 log=$5
    if [[ "${MIMI:-0}" == "1" ]]; then
        BADFS_BACKEND=memory \
        BADFS_DATA_DIR="$data_dir" \
        BADFS_SERVER_ADDR="0.0.0.0:$port" \
        RUST_LOG=warn,tarpc=error \
        nohup "$SERVER_BIN" >"$log" 2>&1 </dev/null &
    else
        BADFS_BACKEND=cxl \
        BADFS_CXL_DEVICE="$pool" \
        BADFS_CXL_POOL_SIZE="$BADFS_POOL_SIZE" \
        BADFS_CXL_WINDOW_BLOCKS="$BADFS_WINDOW_BLOCKS" \
        BADFS_CXL_MAX_WINDOWS="$BADFS_MAX_WINDOWS" \
        BADFS_DATA_DIR="$data_dir" \
        BADFS_SERVER_ADDR="0.0.0.0:$port" \
        RUST_LOG=warn,tarpc=error \
        nohup "$SERVER_BIN" >"$log" 2>&1 </dev/null &
    fi
    eval "PID_$label=$!"
    echo "    server $label pid=$(eval echo \$PID_$label) on :$port pool=$pool"
}

echo "==> Starting BadFS servers"
start_server A "$PORT_A" "$POOL_A" "$DATA_DIR_A" "$LOG_A"
start_server B "$PORT_B" "$POOL_B" "$DATA_DIR_B" "$LOG_B"

# Wait for both ports to accept.
wait_for_server() {
    local label=$1 port=$2 log=$3 pid
    pid=$(eval echo "\$PID_$label")
    until (echo >/dev/tcp/127.0.0.1/"$port") >/dev/null 2>&1; do
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "server $label exited before port $port became ready"
            tail -40 "$log" || true
            exit 1
        fi
        sleep 0.2
    done
}
wait_for_server A "$PORT_A" "$LOG_A"
wait_for_server B "$PORT_B" "$LOG_B"
echo "    both servers ready"

# Write the io500 config the wrapper will run, if not provided.
if [[ ! -f "$CONFIG" ]]; then
    CONFIG=$RUN_DIR/io500-config.ini
    if [[ "$IO500_SCC_INI" == "TRUE" && "$IO500_STONEWALL" != "30" ]]; then
        echo "warning: SCC mode expects IO500_STONEWALL=30 for a valid run"
    elif [[ "$IO500_SCC_INI" == "FALSE" && "$IO500_STONEWALL" != "300" ]]; then
        echo "warning: non-SCC IO500 expects IO500_STONEWALL=300 for a valid run"
    fi
    cat >"$CONFIG" <<EOF
[global]
datadir = $BADFS_BASE_PATH/io500
timestamp-datadir = FALSE
timestamp-resultdir = TRUE
resultdir = $RESULTS
verbosity = 1
scc = $IO500_SCC_INI

[debug]
stonewall-time = $IO500_STONEWALL

[ior-easy]
API = POSIX
transferSize = 2m
blockSize = 9920000m
filePerProc = TRUE

[ior-easy-write]

[mdtest-easy]
n = 1000000

[ior-hard]
segmentCount = 10000000

[mdtest-hard]
n = 1000000

[find]

[ior-easy-read]

[mdtest-easy-stat]

[ior-hard-read]

[mdtest-hard-stat]

[mdtest-easy-delete]

[mdtest-hard-read]

[mdtest-hard-delete]
EOF
fi

# Make sure the intercept "real path" exists in the kernel — io500 will
# create datadir before mounting the bench. Our intercept treats any path
# under BADFS_BASE_PATH as BadFS; everything else is forwarded.
mkdir -p "$BADFS_BASE_PATH/io500" 2>/dev/null || true

echo "==> Running IO500 ($IO500_NP MPI ranks, both ranks use the badfs intercept)"
echo "    pools: $POOL_A , $POOL_B"
echo "    results: $RESULTS"
echo "    hwloc components: $HWLOC_COMPONENTS"

set +e
HWLOC_COMPONENTS="$HWLOC_COMPONENTS" \
mpirun --allow-run-as-root --oversubscribe -np "$IO500_NP" \
    env \
    BADFS_SERVERS="127.0.0.1:$PORT_A,127.0.0.1:$PORT_B" \
    BADFS_BASE_PATH="$BADFS_BASE_PATH" \
    BADFS_DISTRIBUTOR=consistent \
    LD_PRELOAD="$INTERCEPT_SO" \
    RUST_LOG=warn,tarpc=error \
    "$IO500_DIR/io500" "$CONFIG"
IO500_RC=$?
set -e

echo
echo "==> Server A log tail:"; tail -20 "$LOG_A"
echo
echo "==> Server B log tail:"; tail -20 "$LOG_B"
echo
echo "==> Results dir: $RESULTS"
ls -la "$RESULTS" || true
exit "$IO500_RC"
