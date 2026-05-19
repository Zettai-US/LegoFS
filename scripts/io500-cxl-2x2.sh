#!/usr/bin/env bash
#
# IO500 on local CXL, configurable BadFS/CXL servers + MPI client ranks sharing
# the CXL fabric.
#
#   server 0  ←mmap→  /tmp/badfs-cxl/pool0.bin  ←mmap→  clients
#   server 1  ←mmap→  /tmp/badfs-cxl/pool1.bin  ←mmap→  clients
#   ...
#
# Clients see all servers (BADFS_SERVERS) and all pools (each server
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
#   BADFS_SERVER_COUNT    BadFS/CXL server processes     (default 2)
#   BADFS_SERVER_BASE_PORT first server TCP port          (default 3345)
#   BADFS_RUN_ROOT        parent for pools/results        (default /tmp)
#   BADFS_WAL             server metadata WAL             (default 0)
#   BADFS_SNAPSHOT_EVERY  server snapshot operation count (default 1000000000)
#   BADFS_FSYNC_ON_CLOSE  fsync each close in client      (default 0)
#   BADFS_TRACK_OPEN_SET  broadcast open/close tracking   (default 0)
#   IO500_NP              MPI ranks (clients)            (default 2)
#   MIMI                  set to 1 for memory backend (skip CXL pool setup)
#   HWLOC_COMPONENTS      hwloc components for MPI       (default -opencl)
#   IO500_SCC             generate SCC-valid config      (default TRUE)
#   IO500_STONEWALL       write phase runtime seconds    (default 30 if SCC else 300)
#   IO500_MDTEST_N        generated mdtest n             (default 1000000)
#   IO500_IOR_TRANSFER_SIZE generated IOR transfer       (default 2m)
#   IO500_IOR_EASY_BLOCK_SIZE generated ior-easy block   (default 9920000m)
#   IO500_IOR_HARD_SEGMENTS generated ior-hard segments  (default 10000000)

set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
IO500_DIR=${IO500_DIR:-/tmp/io500-src}
BADFS_WINDOW_BLOCKS=${BADFS_WINDOW_BLOCKS:-64}
BADFS_MAX_WINDOWS=${BADFS_MAX_WINDOWS:-64}
BADFS_CXL_HEADER_BYTES=$(( ((24 + (4 + 4 * BADFS_WINDOW_BLOCKS) * BADFS_MAX_WINDOWS + 4095) / 4096) * 4096 ))
BADFS_DEFAULT_POOL_SIZE=$((BADFS_CXL_HEADER_BYTES + BADFS_WINDOW_BLOCKS * BADFS_MAX_WINDOWS * 1024 * 1024))
BADFS_POOL_SIZE=${BADFS_POOL_SIZE:-$BADFS_DEFAULT_POOL_SIZE}
BADFS_BASE_PATH=${BADFS_BASE_PATH:-/badfs}
BADFS_SERVER_COUNT=${BADFS_SERVER_COUNT:-2}
BADFS_SERVER_BASE_PORT=${BADFS_SERVER_BASE_PORT:-3345}
BADFS_RUN_ROOT=${BADFS_RUN_ROOT:-/tmp}
BADFS_WAL=${BADFS_WAL:-0}
BADFS_SNAPSHOT_EVERY=${BADFS_SNAPSHOT_EVERY:-1000000000}
BADFS_FSYNC_ON_CLOSE=${BADFS_FSYNC_ON_CLOSE:-0}
BADFS_TRACK_OPEN_SET=${BADFS_TRACK_OPEN_SET:-0}
IO500_NP=${IO500_NP:-2}
IO500_MDTEST_N=${IO500_MDTEST_N:-1000000}
IO500_IOR_TRANSFER_SIZE=${IO500_IOR_TRANSFER_SIZE:-2m}
IO500_IOR_EASY_BLOCK_SIZE=${IO500_IOR_EASY_BLOCK_SIZE:-9920000m}
IO500_IOR_HARD_SEGMENTS=${IO500_IOR_HARD_SEGMENTS:-10000000}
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
CONFIG_INPUT=${1:-"$ROOT/scripts/io500-cxl-2x2.ini"}
case "$CONFIG_INPUT" in
    /*) CONFIG=$CONFIG_INPUT ;;
    *) CONFIG=$PWD/$CONFIG_INPUT ;;
esac

mkdir -p "$BADFS_RUN_ROOT"
RUN_DIR=$(mktemp -d "$BADFS_RUN_ROOT/badfs-io500-XXXXXX")
RESULTS=$RUN_DIR/io500-results

mkdir -p "$RESULTS"
[[ -x "$IO500_DIR/io500" ]] || { echo "missing executable $IO500_DIR/io500 (set IO500_DIR to a built IO500 checkout)"; exit 1; }

case "$BADFS_SERVER_COUNT" in
    ''|*[!0-9]*) echo "BADFS_SERVER_COUNT must be a positive integer"; exit 1 ;;
esac
if (( BADFS_SERVER_COUNT < 1 )); then
    echo "BADFS_SERVER_COUNT must be >= 1"
    exit 1
fi

PORTS=()
DATA_DIRS=()
POOLS=()
LOGS=()
SERVER_PIDS=()
for ((i = 0; i < BADFS_SERVER_COUNT; i++)); do
    PORTS[$i]=$((BADFS_SERVER_BASE_PORT + i))
    DATA_DIRS[$i]=$RUN_DIR/server-$i
    POOLS[$i]=$RUN_DIR/pool$i.bin
    LOGS[$i]=$RUN_DIR/server-$i.log
    mkdir -p "${DATA_DIRS[$i]}"
done
BADFS_SERVERS_LIST=""
for port in "${PORTS[@]}"; do
    if [[ -n "$BADFS_SERVERS_LIST" ]]; then
        BADFS_SERVERS_LIST+=","
    fi
    BADFS_SERVERS_LIST+="127.0.0.1:$port"
done

cleanup() {
    set +e
    for pid in "${SERVER_PIDS[@]:-}"; do
        [[ -n "$pid" ]] && kill "$pid" 2>/dev/null
    done
    for pid in "${SERVER_PIDS[@]:-}"; do
        [[ -n "$pid" ]] && wait "$pid" 2>/dev/null
    done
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
    echo "==> Allocating $BADFS_SERVER_COUNT CXL pools ($((BADFS_POOL_SIZE/1024/1024)) MiB each)"
    for pool in "${POOLS[@]}"; do
        fallocate -l "$BADFS_POOL_SIZE" "$pool"
    done
fi

start_server() {
    local idx=$1
    local port=${PORTS[$idx]}
    local pool=${POOLS[$idx]}
    local data_dir=${DATA_DIRS[$idx]}
    local log=${LOGS[$idx]}
    if [[ "${MIMI:-0}" == "1" ]]; then
        BADFS_BACKEND=memory \
        BADFS_DATA_DIR="$data_dir" \
        BADFS_WAL="$BADFS_WAL" \
        BADFS_SNAPSHOT_EVERY="$BADFS_SNAPSHOT_EVERY" \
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
        BADFS_WAL="$BADFS_WAL" \
        BADFS_SNAPSHOT_EVERY="$BADFS_SNAPSHOT_EVERY" \
        BADFS_SERVER_ADDR="0.0.0.0:$port" \
        RUST_LOG=warn,tarpc=error \
        nohup "$SERVER_BIN" >"$log" 2>&1 </dev/null &
    fi
    SERVER_PIDS[$idx]=$!
    echo "    server $idx pid=${SERVER_PIDS[$idx]} on :$port pool=$pool"
}

echo "==> Starting BadFS servers"
for ((i = 0; i < BADFS_SERVER_COUNT; i++)); do
    start_server "$i"
done

# Wait for both ports to accept.
wait_for_server() {
    local idx=$1
    local port=${PORTS[$idx]}
    local log=${LOGS[$idx]}
    local pid=${SERVER_PIDS[$idx]}
    until (echo >/dev/tcp/127.0.0.1/"$port") >/dev/null 2>&1; do
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "server $idx exited before port $port became ready"
            tail -40 "$log" || true
            exit 1
        fi
        sleep 0.2
    done
}
for ((i = 0; i < BADFS_SERVER_COUNT; i++)); do
    wait_for_server "$i"
done
echo "    all $BADFS_SERVER_COUNT servers ready"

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
transferSize = $IO500_IOR_TRANSFER_SIZE
blockSize = $IO500_IOR_EASY_BLOCK_SIZE
filePerProc = TRUE

[ior-easy-write]

[mdtest-easy]
n = $IO500_MDTEST_N

[ior-hard]
segmentCount = $IO500_IOR_HARD_SEGMENTS

[mdtest-hard]
n = $IO500_MDTEST_N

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

echo "==> Running IO500 ($IO500_NP MPI ranks, all ranks use the badfs intercept)"
echo "    servers: $BADFS_SERVERS_LIST"
echo "    pools: ${POOLS[*]}"
echo "    results: $RESULTS"
echo "    workdir: $RUN_DIR"
echo "    hwloc components: $HWLOC_COMPONENTS"

set +e
OMPI_MCA_pml="${OMPI_MCA_pml:-ob1}" \
OMPI_MCA_btl="${OMPI_MCA_btl:-self,tcp,sm}" \
OMPI_MCA_mtl="${OMPI_MCA_mtl:-^ofi}" \
HWLOC_COMPONENTS="$HWLOC_COMPONENTS" \
mpirun --allow-run-as-root --oversubscribe --wdir "$RUN_DIR" -np "$IO500_NP" \
    env \
    BADFS_SERVERS="$BADFS_SERVERS_LIST" \
    BADFS_BASE_PATH="$BADFS_BASE_PATH" \
    BADFS_DISTRIBUTOR=consistent \
    BADFS_FSYNC_ON_CLOSE="$BADFS_FSYNC_ON_CLOSE" \
    BADFS_TRACK_OPEN_SET="$BADFS_TRACK_OPEN_SET" \
    LD_PRELOAD="$INTERCEPT_SO" \
    RUST_LOG=warn,tarpc=error \
    "$IO500_DIR/io500" "$CONFIG"
IO500_RC=$?
set -e

for ((i = 0; i < BADFS_SERVER_COUNT; i++)); do
    echo
    echo "==> Server $i log tail:"
    tail -20 "${LOGS[$i]}"
done
echo
echo "==> Results dir: $RESULTS"
ls -la "$RESULTS" || true
exit "$IO500_RC"
