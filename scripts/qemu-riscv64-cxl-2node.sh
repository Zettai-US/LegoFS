#!/usr/bin/env bash
#
# Boot two qemu-system-riscv64 guests and run a BadFS POSIX benchmark through
# the RISC-V libsyscall_intercept backend. The guests share a QEMU ivshmem
# region backed by /dev/shm so the BadFS server can use its cxl backend from
# inside the guest even when the host RISC-V QEMU build has no CXL Type-3 device.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TARGET="${TARGET:-riscv64gc-unknown-linux-gnu}"
QEMU="${QEMU:-qemu-system-riscv64}"
LINKER="${CARGO_TARGET_RISCV64GC_UNKNOWN_LINUX_GNU_LINKER:-riscv64-linux-gnu-gcc}"
CROSS_COMPILE="${CROSS_COMPILE:-riscv64-linux-gnu-}"
CXLMEMSIM_ROOT="${CXLMEMSIM_ROOT:-/home/victoryang00/CXLMemSim}"
SYSINT_ROOT="${SYSINT_ROOT:-$ROOT/../syscall_intercept}"
LINUX_SRC="${LINUX_SRC:-/home/victoryang00/cxl}"
CXL_KERNEL_TAR="${CXL_KERNEL_TAR:-/home/victoryang00/cxl_kernel.tar.gz}"
WORKDIR="${WORKDIR:-$ROOT/target/qemu-riscv64-cxl-2node}"
SYSINT_BUILD="${SYSINT_BUILD:-$WORKDIR/libsyscall_intercept-riscv}"
SYSINT_SRC_COPY="${SYSINT_SRC_COPY:-$WORKDIR/syscall_intercept-src}"
KERNEL_BUILD="${KERNEL_BUILD:-/tmp/badfs-riscv-kernel}"
QEMU_KERNEL="${QEMU_KERNEL:-$KERNEL_BUILD/arch/riscv/boot/Image}"
QEMU_BIOS="${QEMU_BIOS:-/usr/lib/riscv64-linux-gnu/opensbi/generic/fw_jump.bin}"
QEMU_CPUS="${QEMU_CPUS:-2}"
QEMU_MEMORY="${QEMU_MEMORY:-1024M}"
SERVER_FWD_PORT="${SERVER_FWD_PORT:-13345}"
CXL_SIZE_MB="${CXL_SIZE_MB:-512}"
CXL_SHM="${CXL_SHM:-/dev/shm/cxlmemsim_shared}"
CXLMEMSIM_TOPOLOGY="${CXLMEMSIM_TOPOLOGY:-$CXLMEMSIM_ROOT/qemu_integration/topology_simple.txt}"
CXLMEMSIM_COMM_MODE="${CXLMEMSIM_COMM_MODE:-}"
CXLMEMSIM_PGAS_NAME="${CXLMEMSIM_PGAS_NAME:-/cxlmemsim_pgas}"
CXLMEMSIM_PGAS_FILE="/dev/shm/${CXLMEMSIM_PGAS_NAME#/}"
BADFS_CXL_POOL_SIZE="${BADFS_CXL_POOL_SIZE:-${CXL_SIZE_MB}M}"
BADFS_CXL_WINDOW_BLOCKS="${BADFS_CXL_WINDOW_BLOCKS:-16}"
BADFS_CXL_MAX_WINDOWS="${BADFS_CXL_MAX_WINDOWS:-16}"
BADFS_BENCH_FILE_SIZE="${BADFS_BENCH_FILE_SIZE:-16777216}"
BADFS_BENCH_BLOCK_SIZE="${BADFS_BENCH_BLOCK_SIZE:-1048576}"
BADFS_BENCH_ITERATIONS="${BADFS_BENCH_ITERATIONS:-2}"
BADFS_BENCH_PATH="${BADFS_BENCH_PATH:-/badfs/bench-node1.dat}"
BADFS_WORKLOAD="${BADFS_WORKLOAD:-posix}"
if [[ -z "$CXLMEMSIM_COMM_MODE" ]]; then
    if [[ "$BADFS_WORKLOAD" == "pgas" ]]; then
        CXLMEMSIM_COMM_MODE="pgas-shm"
    else
        CXLMEMSIM_COMM_MODE="shm"
    fi
fi
BADFS_BACKEND="${BADFS_BACKEND:-}"
if [[ -z "$BADFS_BACKEND" ]]; then
    if [[ "$BADFS_WORKLOAD" != "pgas" && ( "$CXLMEMSIM_COMM_MODE" == "pgas" || "$CXLMEMSIM_COMM_MODE" == "pgas-shm" ) ]]; then
        BADFS_BACKEND="cxl-pgas"
    else
        BADFS_BACKEND="cxl"
    fi
fi
BADFS_WAL="${BADFS_WAL:-0}"
BADFS_SNAPSHOT_EVERY="${BADFS_SNAPSHOT_EVERY:-1000000000}"
BADFS_FSYNC_ON_CLOSE="${BADFS_FSYNC_ON_CLOSE:-0}"
BADFS_TRACK_OPEN_SET="${BADFS_TRACK_OPEN_SET:-0}"
BADFS_IO500_STONEWALL="${BADFS_IO500_STONEWALL:-1}"
BADFS_IO500_IOR_EASY_BLOCK_SIZE="${BADFS_IO500_IOR_EASY_BLOCK_SIZE:-16m}"
BADFS_IO500_IOR_HARD_SEGMENTS="${BADFS_IO500_IOR_HARD_SEGMENTS:-1}"
BADFS_IO500_MDTEST_N="${BADFS_IO500_MDTEST_N:-1000}"
BADFS_IO500_RESULTDIR="${BADFS_IO500_RESULTDIR:-/tmp/io500-results}"
IO500_SRC="${IO500_SRC:-/tmp/io500-src}"
IO500_RISCV_DIR="${IO500_RISCV_DIR:-$WORKDIR/io500-riscv64-single/io500-src}"
CXL_QEMU_MAP_SIZE="${CXL_QEMU_MAP_SIZE:-}"
CXL_PGAS_SERVER_FILE_SIZE_BYTES="${CXL_PGAS_SERVER_FILE_SIZE_BYTES:-$((256 + (64 * 256) + ((CXL_SIZE_MB * 1024 * 1024 / 64) * 128)))}"
CXL_PGAS_MAP_SIZE_BYTES="${CXL_PGAS_MAP_SIZE_BYTES:-}"
if [[ -z "$CXL_PGAS_MAP_SIZE_BYTES" ]]; then
    CXL_PGAS_MAP_SIZE_BYTES=1
    while (( CXL_PGAS_MAP_SIZE_BYTES < CXL_PGAS_SERVER_FILE_SIZE_BYTES )); do
        CXL_PGAS_MAP_SIZE_BYTES=$((CXL_PGAS_MAP_SIZE_BYTES * 2))
    done
fi
if [[ "$CXLMEMSIM_COMM_MODE" == "pgas" || "$CXLMEMSIM_COMM_MODE" == "pgas-shm" ]]; then
    CXL_SHM="$CXLMEMSIM_PGAS_FILE"
    CXL_QEMU_MAP_SIZE="${CXL_QEMU_MAP_SIZE:-$CXL_PGAS_MAP_SIZE_BYTES}"
else
    CXL_QEMU_MAP_SIZE="${CXL_QEMU_MAP_SIZE:-${CXL_SIZE_MB}M}"
fi
CXL_PGAS_OPS="${CXL_PGAS_OPS:-8192}"
CXL_PGAS_BYTES="${CXL_PGAS_BYTES:-64}"
BADFS_STATS_INTERVAL_SECS="${BADFS_STATS_INTERVAL_SECS:-1}"
BADFS_RUST_LOG="${BADFS_RUST_LOG:-info,tarpc=error}"
KEEP_VMS="${KEEP_VMS:-0}"

INITRAMFS_COMMON="$WORKDIR/initramfs-common"
NODE0_DIR="$WORKDIR/node0"
NODE1_DIR="$WORKDIR/node1"
NODE0_INITRAMFS="$WORKDIR/node0.cpio.gz"
NODE1_INITRAMFS="$WORKDIR/node1.cpio.gz"
NODE0_LOG="$WORKDIR/node0.log"
NODE1_LOG="$WORKDIR/node1.log"
CXLMEMSIM_LOG="$WORKDIR/cxlmemsim-server.log"

CXLMEMSIM_PID=""
QEMU0_PID=""
QEMU1_PID=""

cleanup() {
    local rc=$?
    set +e
    if [[ "$KEEP_VMS" != "1" ]]; then
        [[ -n "$QEMU1_PID" ]] && kill "$QEMU1_PID" 2>/dev/null
        [[ -n "$QEMU0_PID" ]] && kill "$QEMU0_PID" 2>/dev/null
        wait "$QEMU1_PID" "$QEMU0_PID" 2>/dev/null
    fi
    if [[ -n "$CXLMEMSIM_PID" ]]; then
        kill "$CXLMEMSIM_PID" 2>/dev/null
        wait "$CXLMEMSIM_PID" 2>/dev/null
    fi
    exit "$rc"
}
trap cleanup EXIT

jobs_n() {
    command -v nproc >/dev/null && nproc || echo 4
}

need() {
    command -v "$1" >/dev/null || {
        echo "missing required command: $1" >&2
        exit 2
    }
}

build_kernel() {
    if [[ -s "$QEMU_KERNEL" ]]; then
        echo "==> Using RISC-V kernel: $QEMU_KERNEL"
        return
    fi

    if [[ -f "$LINUX_SRC/.config" || -d "$LINUX_SRC/include/config" || -d "$LINUX_SRC/arch/riscv/include/generated" ]]; then
        if [[ ! -f "$CXL_KERNEL_TAR" ]]; then
            echo "kernel source $LINUX_SRC has in-tree build artifacts and $CXL_KERNEL_TAR is missing" >&2
            echo "set LINUX_SRC to a clean kernel tree or QEMU_KERNEL to an existing RISC-V Image" >&2
            exit 2
        fi
        local extracted="/tmp/badfs-cxl-kernel-src/cxl"
        if [[ ! -f "$extracted/Makefile" ]]; then
            echo "==> Extracting clean kernel source from $CXL_KERNEL_TAR"
            mkdir -p /tmp/badfs-cxl-kernel-src
            tar -xzf "$CXL_KERNEL_TAR" -C /tmp/badfs-cxl-kernel-src
        fi
        LINUX_SRC="$extracted"
        if [[ -f "$LINUX_SRC/.config" || -d "$LINUX_SRC/include/config" || -d "$LINUX_SRC/arch/riscv/include/generated" ]]; then
            echo "==> Cleaning extracted kernel copy under /tmp"
            make -C "$LINUX_SRC" ARCH=riscv mrproper
        fi
    fi

    echo "==> Building RISC-V Linux Image under $KERNEL_BUILD"
    make -C "$LINUX_SRC" O="$KERNEL_BUILD" ARCH=riscv CROSS_COMPILE="$CROSS_COMPILE" defconfig
    "$LINUX_SRC/scripts/config" --file "$KERNEL_BUILD/.config" \
        -e DEVTMPFS -e DEVTMPFS_MOUNT \
        -e PCI -e PCI_HOST_GENERIC \
        -e VIRTIO -e VIRTIO_PCI -e VIRTIO_NET \
        -e NET -e INET -e SYSFS -e TMPFS
    make -C "$LINUX_SRC" O="$KERNEL_BUILD" ARCH=riscv CROSS_COMPILE="$CROSS_COMPILE" olddefconfig
    make -C "$LINUX_SRC" O="$KERNEL_BUILD" ARCH=riscv CROSS_COMPILE="$CROSS_COMPILE" -j"$(jobs_n)" Image
}

build_libsyscall_intercept() {
    if [[ -s "$SYSINT_BUILD/libsyscall_intercept.so.0.1.0" ]]; then
        echo "==> Using RISC-V libsyscall_intercept: $SYSINT_BUILD/libsyscall_intercept.so.0.1.0"
        return
    fi

    if [[ ! -f "$SYSINT_SRC_COPY/CMakeLists.txt" ]]; then
        echo "==> Copying libsyscall_intercept source for cross-build patching"
        rm -rf "$SYSINT_SRC_COPY"
        cp -a "$SYSINT_ROOT" "$SYSINT_SRC_COPY"
        perl -0pi -e 's/check_language\(CXX\)\nif\(CMAKE_CXX_COMPILER\).*?endif\(\)/# Cross-build wrapper: skip host CXX sanity binary.\n/s' "$SYSINT_SRC_COPY/CMakeLists.txt"
    fi

    if [[ -f "$SYSINT_BUILD/CMakeCache.txt" ]]; then
        rm -rf "$SYSINT_BUILD"
    fi

    echo "==> Building RISC-V libsyscall_intercept under $SYSINT_BUILD"
    CC="$LINKER" cmake -S "$SYSINT_SRC_COPY" -B "$SYSINT_BUILD" \
        -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_SYSTEM_NAME=Linux \
        -DCMAKE_SYSTEM_PROCESSOR=riscv64 \
        -DCMAKE_C_COMPILER="$LINKER" \
        -DBUILD_TESTS=OFF \
        -DBUILD_EXAMPLES=OFF \
        -DSTATIC_CAPSTONE=ON \
        -DTREAT_WARNINGS_AS_ERRORS=OFF
    cmake --build "$SYSINT_BUILD" -j"$(jobs_n)"
}

build_badfs() {
    echo "==> Building BadFS RISC-V server and preload"
    export CARGO_TARGET_RISCV64GC_UNKNOWN_LINUX_GNU_LINKER="$LINKER"

    CARGO_TARGET_DIR="$WORKDIR/cargo-static" \
    RUSTFLAGS="-C target-feature=+crt-static ${RUSTFLAGS:-}" \
        cargo build --release --target "$TARGET" -p badfs-server

    CARGO_TARGET_DIR="$WORKDIR/cargo-dynamic" \
    LIBSYSCALL_INTERCEPT_LIB_DIR="$SYSINT_BUILD" \
        cargo build --release --target "$TARGET" -p badfs-intercept --features syscall-intercept-backend
}

build_io500() {
    if [[ "$BADFS_WORKLOAD" != "io500" ]]; then
        return
    fi
    OUT_DIR="$WORKDIR/io500-riscv64-single" \
    IO500_SRC="$IO500_SRC" \
    TARGET="$TARGET" \
    CARGO_TARGET_RISCV64GC_UNKNOWN_LINUX_GNU_LINKER="$LINKER" \
    CROSS_COMPILE="$CROSS_COMPILE" \
        "$ROOT/scripts/build-riscv-io500-single-rank.sh"
    [[ -x "$IO500_RISCV_DIR/io500" ]] || {
        echo "missing RISC-V IO500 binary: $IO500_RISCV_DIR/io500" >&2
        exit 2
    }
}

write_posix_bench() {
    cat >"$WORKDIR/posix_badfs_bench.c" <<'EOF'
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/types.h>
#include <unistd.h>

static size_t env_size(const char *name, size_t fallback)
{
    const char *value = getenv(name);
    if (value == NULL || value[0] == '\0') return fallback;
    char *end = NULL;
    unsigned long long parsed = strtoull(value, &end, 0);
    return end && *end == '\0' && parsed > 0 ? (size_t)parsed : fallback;
}

static double now_sec(void)
{
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (double)tv.tv_sec + (double)tv.tv_usec / 1000000.0;
}

static void die(const char *what)
{
    fprintf(stderr, "%s: %s\n", what, strerror(errno));
    exit(1);
}

static void write_full(int fd, const uint8_t *buf, size_t len)
{
    size_t done = 0;
    while (done < len) {
        ssize_t rc = write(fd, buf + done, len - done);
        if (rc < 0) die("write");
        if (rc == 0) {
            fprintf(stderr, "write returned 0\n");
            exit(1);
        }
        done += (size_t)rc;
    }
}

static size_t read_full(int fd, uint8_t *buf, size_t len)
{
    size_t done = 0;
    while (done < len) {
        ssize_t rc = read(fd, buf + done, len - done);
        if (rc < 0) die("read");
        if (rc == 0) break;
        done += (size_t)rc;
    }
    return done;
}

int main(void)
{
    const char *path = getenv("BADFS_BENCH_PATH");
    if (path == NULL || path[0] == '\0') path = "/badfs/bench-node1.dat";

    size_t file_size = env_size("BADFS_BENCH_FILE_SIZE", 16 * 1024 * 1024);
    size_t block_size = env_size("BADFS_BENCH_BLOCK_SIZE", 1024 * 1024);
    size_t iterations = env_size("BADFS_BENCH_ITERATIONS", 2);
    if (block_size > file_size) block_size = file_size;

    uint8_t *wbuf = malloc(block_size);
    uint8_t *rbuf = malloc(block_size);
    if (!wbuf || !rbuf) die("malloc");
    for (size_t i = 0; i < block_size; i++) wbuf[i] = (uint8_t)(i % 251);

    int fd = open(path, O_CREAT | O_TRUNC | O_RDWR, 0644);
    if (fd < 0) die("open");

    size_t written = 0;
    double write_start = now_sec();
    for (size_t it = 0; it < iterations; it++) {
        if (lseek(fd, 0, SEEK_SET) < 0) die("lseek write");
        size_t off = 0;
        while (off < file_size) {
            size_t len = block_size;
            if (len > file_size - off) len = file_size - off;
            write_full(fd, wbuf, len);
            written += len;
            off += len;
        }
    }
    double write_secs = now_sec() - write_start;

    size_t read_bytes = 0;
    uint64_t checksum = 0;
    double read_start = now_sec();
    for (size_t it = 0; it < iterations; it++) {
        if (lseek(fd, 0, SEEK_SET) < 0) die("lseek read");
        size_t off = 0;
        while (off < file_size) {
            size_t len = block_size;
            if (len > file_size - off) len = file_size - off;
            size_t got = read_full(fd, rbuf, len);
            for (size_t i = 0; i < got; i++) checksum += rbuf[i];
            read_bytes += got;
            off += len;
        }
    }
    double read_secs = now_sec() - read_start;

    if (close(fd) < 0) die("close");
    printf("badfs_posix_bench file_size=%zu block_size=%zu iterations=%zu written_bytes=%zu read_bytes=%zu write_secs=%.6f read_secs=%.6f write_mib_s=%.3f read_mib_s=%.3f checksum=%llu\n",
           file_size, block_size, iterations, written, read_bytes,
           write_secs, read_secs,
           write_secs > 0.0 ? (double)written / (1024.0 * 1024.0) / write_secs : 0.0,
           read_secs > 0.0 ? (double)read_bytes / (1024.0 * 1024.0) / read_secs : 0.0,
           (unsigned long long)checksum);
    return read_bytes == file_size * iterations ? 0 : 2;
}
EOF
    "$LINKER" -O2 -Wall "$WORKDIR/posix_badfs_bench.c" -o "$WORKDIR/posix-bench"
}

write_pgas_bench() {
    cat >"$WORKDIR/cxlmemsim_pgas_bench.c" <<'EOF'
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <sched.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define CXL_SHM_MAGIC 0x43584C53484D454DULL
#define CXL_SHM_MAX_SLOTS 64
#define CXL_SHM_CACHELINE_SIZE 64
#define CXL_SHM_REQ_NONE 0
#define CXL_SHM_REQ_READ 1
#define CXL_SHM_REQ_WRITE 2
#define CXL_SHM_RESP_NONE 0
#define CXL_SHM_RESP_OK 1

typedef struct {
    uint8_t cache_state;
    uint8_t owner_id;
    uint16_t sharers_bitmap;
    uint32_t access_count;
    uint64_t last_access_time;
    uint64_t virtual_addr;
    uint64_t physical_addr;
    uint32_t version;
    uint8_t flags;
    uint8_t reserved[23];
} __attribute__((packed)) cxl_cacheline_metadata_t;

typedef struct {
    volatile uint32_t req_type;
    volatile uint32_t resp_status;
    volatile uint64_t addr;
    volatile uint64_t size;
    volatile uint64_t value;
    volatile uint64_t expected;
    volatile uint64_t latency_ns;
    volatile uint64_t timestamp;
    uint8_t data[CXL_SHM_CACHELINE_SIZE];
    cxl_cacheline_metadata_t metadata;
} __attribute__((aligned(256))) cxl_shm_slot_t;

typedef struct {
    uint64_t magic;
    uint32_t version;
    uint32_t num_slots;
    volatile uint32_t server_ready;
    uint32_t flags;
    uint64_t memory_base;
    uint64_t memory_size;
    uint64_t num_cachelines;
    uint32_t metadata_enabled;
    uint32_t entry_size;
    uint8_t padding[64 - 56];
    cxl_shm_slot_t slots[];
} __attribute__((aligned(64))) cxl_shm_header_t;

static uint64_t nsec_now(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static size_t env_size(const char *name, size_t fallback)
{
    const char *value = getenv(name);
    if (!value || value[0] == '\0') return fallback;
    char *end = NULL;
    unsigned long long parsed = strtoull(value, &end, 0);
    return end && *end == '\0' && parsed > 0 ? (size_t)parsed : fallback;
}

static void sleep_100us(void)
{
    struct timespec ts = {.tv_sec = 0, .tv_nsec = 100000L};
    nanosleep(&ts, NULL);
}

static void die_errno(const char *what)
{
    fprintf(stderr, "%s: %s\n", what, strerror(errno));
    exit(1);
}

static int wait_resp(cxl_shm_slot_t *slot, uint64_t timeout_ns)
{
    uint64_t deadline = nsec_now() + timeout_ns;
    while (nsec_now() < deadline) {
        uint32_t resp = __atomic_load_n(&slot->resp_status, __ATOMIC_ACQUIRE);
        if (resp != CXL_SHM_RESP_NONE) return resp == CXL_SHM_RESP_OK ? 0 : -1;
        sched_yield();
    }
    return -2;
}

static int wait_idle(cxl_shm_slot_t *slot, uint64_t timeout_ns)
{
    uint64_t deadline = nsec_now() + timeout_ns;
    while (nsec_now() < deadline) {
        if (__atomic_load_n(&slot->req_type, __ATOMIC_ACQUIRE) == CXL_SHM_REQ_NONE) return 0;
        sched_yield();
    }
    return -1;
}

static int submit(cxl_shm_slot_t *slot, uint32_t req, uint64_t addr, size_t size)
{
    if (wait_idle(slot, 5000000000ULL) != 0) return -1;
    __atomic_store_n(&slot->resp_status, CXL_SHM_RESP_NONE, __ATOMIC_RELEASE);
    slot->addr = addr;
    slot->size = size;
    slot->timestamp = nsec_now();
    __atomic_thread_fence(__ATOMIC_RELEASE);
    __atomic_store_n(&slot->req_type, req, __ATOMIC_RELEASE);
    int rc = wait_resp(slot, 5000000000ULL);
    if (rc == 0) __atomic_store_n(&slot->resp_status, CXL_SHM_RESP_NONE, __ATOMIC_RELEASE);
    return rc;
}

int main(void)
{
    const char *path = getenv("BADFS_CXL_DEVICE");
    if (!path || path[0] == '\0') {
        fprintf(stderr, "BADFS_CXL_DEVICE is not set\n");
        return 2;
    }

    size_t map_size = env_size("CXL_PGAS_MAP_SIZE", 0);
    size_t ops = env_size("CXL_PGAS_OPS", 8192);
    size_t bytes = env_size("CXL_PGAS_BYTES", 64);
    if (bytes > CXL_SHM_CACHELINE_SIZE) bytes = CXL_SHM_CACHELINE_SIZE;

    int fd = open(path, O_RDWR | O_SYNC);
    if (fd < 0) die_errno("open ivshmem resource");
    if (map_size == 0) {
        struct stat st;
        if (fstat(fd, &st) == 0 && st.st_size > 0) map_size = (size_t)st.st_size;
    }
    if (map_size == 0) {
        fprintf(stderr, "CXL_PGAS_MAP_SIZE is required for sysfs resource mmap\n");
        return 2;
    }

    void *mapped = mmap(NULL, map_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (mapped == MAP_FAILED) die_errno("mmap ivshmem resource");
    close(fd);

    cxl_shm_header_t *header = (cxl_shm_header_t *)mapped;
    for (int i = 0; i < 50000; i++) {
        if (header->magic == CXL_SHM_MAGIC &&
            __atomic_load_n(&header->server_ready, __ATOMIC_ACQUIRE) != 0) {
            break;
        }
        sleep_100us();
    }

    if (header->magic != CXL_SHM_MAGIC) {
        fprintf(stderr, "bad PGAS magic: 0x%016" PRIx64 "\n", header->magic);
        return 2;
    }
    if (__atomic_load_n(&header->server_ready, __ATOMIC_ACQUIRE) == 0) {
        fprintf(stderr, "PGAS server never became ready\n");
        return 2;
    }
    if (header->num_slots == 0 || header->num_slots > CXL_SHM_MAX_SLOTS || header->memory_size < 64) {
        fprintf(stderr, "bad PGAS header: slots=%u memory_size=%" PRIu64 "\n",
                header->num_slots, header->memory_size);
        return 2;
    }

    uint32_t slot_idx = (uint32_t)(getpid() % header->num_slots);
    cxl_shm_slot_t *slot = &header->slots[slot_idx];
    uint8_t write_pattern[CXL_SHM_CACHELINE_SIZE];
    uint64_t checksum = 0;

    uint64_t start = nsec_now();
    for (size_t i = 0; i < ops; i++) {
        uint64_t line = i % header->num_cachelines;
        uint64_t addr = line * CXL_SHM_CACHELINE_SIZE;
        for (size_t j = 0; j < bytes; j++) write_pattern[j] = (uint8_t)((i + j) & 0xff);
        memcpy(slot->data, write_pattern, bytes);
        if (submit(slot, CXL_SHM_REQ_WRITE, addr, bytes) != 0) {
            fprintf(stderr, "PGAS write failed at op=%zu addr=%" PRIu64 "\n", i, addr);
            return 1;
        }
        memset(slot->data, 0, CXL_SHM_CACHELINE_SIZE);
        if (submit(slot, CXL_SHM_REQ_READ, addr, bytes) != 0) {
            fprintf(stderr, "PGAS read failed at op=%zu addr=%" PRIu64 "\n", i, addr);
            return 1;
        }
        for (size_t j = 0; j < bytes; j++) checksum += slot->data[j];
    }
    uint64_t elapsed = nsec_now() - start;

    double secs = (double)elapsed / 1000000000.0;
    double mib = (double)(ops * bytes * 2) / (1024.0 * 1024.0);
    printf("cxlmemsim_pgas_bench slots=%u slot=%u memory_size=%" PRIu64
           " ops=%zu writes=%zu reads=%zu bytes_per_op=%zu secs=%.6f mib_s=%.3f kops_s=%.3f checksum=%" PRIu64 "\n",
           header->num_slots, slot_idx, header->memory_size, ops, ops, ops, bytes, secs,
           secs > 0.0 ? mib / secs : 0.0,
           secs > 0.0 ? ((double)ops * 2.0) / 1000.0 / secs : 0.0,
           checksum);
    munmap(mapped, map_size);
    return 0;
}
EOF
    "$LINKER" -static -O2 -Wall "$WORKDIR/cxlmemsim_pgas_bench.c" -o "$WORKDIR/pgas-bench"
}

copy_riscv_runtime_libs() {
    local root="$1"
    mkdir -p "$root/lib"
    cp /usr/riscv64-linux-gnu/lib/ld-linux-riscv64-lp64d.so.1 "$root/lib/"
    cp /usr/riscv64-linux-gnu/lib/libc.so.6 "$root/lib/"
    cp /usr/riscv64-linux-gnu/lib/libgcc_s.so.1 "$root/lib/"
    cp /usr/riscv64-linux-gnu/lib/libdl.so.2 "$root/lib/"
    cp /usr/riscv64-linux-gnu/lib/libm.so.6 "$root/lib/"
    cp /usr/riscv64-linux-gnu/lib/libpthread.so.0 "$root/lib/"
    cp /usr/riscv64-linux-gnu/lib/librt.so.1 "$root/lib/"
}

write_init() {
    cat >"$WORKDIR/init.c" <<'EOF'
#include <arpa/inet.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <net/if.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/mount.h>
#include <sys/reboot.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static void mkdir_p(const char *path)
{
    if (mkdir(path, 0755) < 0 && errno != EEXIST) perror(path);
}

static void mount_optional(const char *source, const char *target, const char *type)
{
    if (mount(source, target, type, 0, NULL) < 0 && errno != EBUSY) perror(target);
}

static void sleep_ms(long ms)
{
    struct timespec ts = {.tv_sec = ms / 1000, .tv_nsec = (ms % 1000) * 1000000L};
    while (nanosleep(&ts, &ts) < 0 && errno == EINTR) {}
}

static int set_ifaddr(int fd, const char *ifname, const char *addr_s, const char *mask_s)
{
    struct ifreq ifr;
    struct sockaddr_in addr;
    memset(&ifr, 0, sizeof(ifr));
    snprintf(ifr.ifr_name, sizeof(ifr.ifr_name), "%s", ifname);

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    if (inet_pton(AF_INET, addr_s, &addr.sin_addr) != 1) return -1;
    memcpy(&ifr.ifr_addr, &addr, sizeof(addr));
    if (ioctl(fd, SIOCSIFADDR, &ifr) < 0) return -1;

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    if (inet_pton(AF_INET, mask_s, &addr.sin_addr) != 1) return -1;
    memcpy(&ifr.ifr_netmask, &addr, sizeof(addr));
    if (ioctl(fd, SIOCSIFNETMASK, &ifr) < 0) return -1;

    if (ioctl(fd, SIOCGIFFLAGS, &ifr) < 0) return -1;
    ifr.ifr_flags |= IFF_UP | IFF_RUNNING;
    if (strcmp(ifname, "lo") == 0) ifr.ifr_flags |= IFF_LOOPBACK;
    return ioctl(fd, SIOCSIFFLAGS, &ifr);
}

static void configure_network(void)
{
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        perror("socket(AF_INET)");
        return;
    }
    if (set_ifaddr(fd, "lo", "127.0.0.1", "255.0.0.0") < 0) perror("configure lo");
    for (int i = 0; i < 50; i++) {
        if (set_ifaddr(fd, "eth0", "10.0.2.15", "255.255.255.0") == 0) break;
        sleep_ms(100);
    }
    close(fd);
}

static void load_env_file(const char *path)
{
    FILE *file = fopen(path, "r");
    if (!file) {
        perror(path);
        return;
    }
    char line[4096];
    while (fgets(line, sizeof(line), file)) {
        char *nl = strchr(line, '\n');
        if (nl) *nl = '\0';
        if (line[0] == '\0' || line[0] == '#') continue;
        char *eq = strchr(line, '=');
        if (!eq) continue;
        *eq = '\0';
        if (setenv(line, eq + 1, 1) < 0) perror("setenv");
    }
    fclose(file);
}

static int read_first_line(const char *path, char *buf, size_t len)
{
    FILE *file = fopen(path, "r");
    if (!file) return -1;
    char *got = fgets(buf, len, file);
    fclose(file);
    if (!got) return -1;
    char *nl = strchr(buf, '\n');
    if (nl) *nl = '\0';
    return 0;
}

static int is_ivshmem_device(const char *devdir)
{
    char path[512], vendor[64], device[64];
    snprintf(path, sizeof(path), "%s/vendor", devdir);
    if (read_first_line(path, vendor, sizeof(vendor)) < 0) return 0;
    snprintf(path, sizeof(path), "%s/device", devdir);
    if (read_first_line(path, device, sizeof(device)) < 0) return 0;
    return strcmp(vendor, "0x1af4") == 0 &&
           (strcmp(device, "0x1110") == 0 || strcmp(device, "0x1111") == 0);
}

static const char *find_ivshmem_resource(void)
{
    static char resource[512];
    for (int retry = 0; retry < 50; retry++) {
        DIR *dir = opendir("/sys/bus/pci/devices");
        if (!dir) {
            sleep_ms(100);
            continue;
        }
        struct dirent *ent;
        while ((ent = readdir(dir)) != NULL) {
            if (ent->d_name[0] == '.') continue;
            char devdir[512];
            snprintf(devdir, sizeof(devdir), "/sys/bus/pci/devices/%s", ent->d_name);
            if (!is_ivshmem_device(devdir)) continue;

            snprintf(resource, sizeof(resource), "%s/resource2", devdir);
            if (access(resource, R_OK | W_OK) == 0) {
                closedir(dir);
                return resource;
            }
            snprintf(resource, sizeof(resource), "%s/resource0", devdir);
            if (access(resource, R_OK | W_OK) == 0) {
                closedir(dir);
                return resource;
            }
        }
        closedir(dir);
        sleep_ms(100);
    }
    return NULL;
}

static pid_t spawn(const char *path)
{
    pid_t pid = fork();
    if (pid < 0) {
        perror("fork");
        return -1;
    }
    if (pid == 0) {
        execl(path, path, (char *)NULL);
        perror(path);
        _exit(127);
    }
    return pid;
}

static pid_t spawn_one_arg(const char *path, const char *arg)
{
    pid_t pid = fork();
    if (pid < 0) {
        perror("fork");
        return -1;
    }
    if (pid == 0) {
        execl(path, path, arg, (char *)NULL);
        perror(path);
        _exit(127);
    }
    return pid;
}

static int wait_child(pid_t pid)
{
    int status = 127;
    if (pid >= 0 && waitpid(pid, &status, 0) < 0) {
        perror("waitpid");
        return 127;
    }
    if (WIFEXITED(status)) return WEXITSTATUS(status);
    return 128;
}

int main(void)
{
    printf("badfs qemu-riscv64 cxl init: preparing guest\n");
    mkdir_p("/proc");
    mkdir_p("/sys");
    mkdir_p("/dev");
    mkdir_p("/tmp");
    mkdir_p("/run");
    mkdir_p("/data");
    mkdir_p("/badfs");
    mount_optional("proc", "/proc", "proc");
    mount_optional("sysfs", "/sys", "sysfs");
    mount_optional("devtmpfs", "/dev", "devtmpfs");
    configure_network();
    load_env_file("/etc/node.env");
    setenv("LD_LIBRARY_PATH", "/lib", 1);
    const char *rust_log = getenv("BADFS_RUST_LOG");
    setenv("RUST_LOG", rust_log ? rust_log : "warn,tarpc=error", 1);

    const char *resource = find_ivshmem_resource();
    if (!resource) {
        fprintf(stderr, "no ivshmem PCI resource found\n");
        reboot(RB_POWER_OFF);
        return 2;
    }
    setenv("BADFS_CXL_DEVICE", resource, 1);
    printf("ivshmem resource: %s\n", resource);

    const char *role = getenv("NODE_ROLE");
    const char *workload = getenv("BADFS_WORKLOAD");
    if (role && strcmp(role, "server") == 0) {
        if (workload && strcmp(workload, "pgas") == 0) {
            printf("NODE_READY pgas-server-idle\n");
            fflush(stdout);
            for (;;) pause();
        }
        if (getenv("BADFS_BACKEND") == NULL) setenv("BADFS_BACKEND", "cxl", 1);
        setenv("BADFS_DATA_DIR", "/data", 1);
        setenv("BADFS_SERVER_ADDR", "0.0.0.0:3345", 1);
        printf("NODE_READY server\n");
        fflush(stdout);
        pid_t server = spawn("/bin/badfs-server");
        if (server < 0) return 127;
        for (;;) pause();
    }

    sleep_ms(4000);
    if (workload && strcmp(workload, "pgas") == 0) {
        printf("NODE_READY pgas-client\n");
        fflush(stdout);
        pid_t pgas = spawn("/bin/pgas-bench");
        int rc = wait_child(pgas);
        printf("badfs qemu-riscv64 cxl init: benchmark exited rc=%d, powering off\n", rc);
        fflush(stdout);
        sync();
        reboot(RB_POWER_OFF);
        return rc;
    }

    setenv("LD_PRELOAD", "/lib/libbadfs_intercept.so", 1);
    printf("NODE_READY client\n");
    fflush(stdout);
    pid_t bench;
    if (workload && strcmp(workload, "io500") == 0) {
        mkdir_p("/badfs/io500");
        const char *resultdir = getenv("BADFS_IO500_RESULTDIR");
        mkdir_p(resultdir ? resultdir : "/tmp/io500-results");
        bench = spawn_one_arg("/bin/io500", "/etc/io500.ini");
    } else {
        bench = spawn("/bin/posix-bench");
    }
    int rc = wait_child(bench);
    printf("badfs qemu-riscv64 cxl init: benchmark exited rc=%d, powering off\n", rc);
    fflush(stdout);
    sync();
    reboot(RB_POWER_OFF);
    return rc;
}
EOF
    "$LINKER" -static -O2 "$WORKDIR/init.c" -o "$WORKDIR/init"
}

write_io500_config() {
    local out="$1"
    cat >"$out" <<EOF
[global]
datadir = /badfs/io500
timestamp-datadir = FALSE
timestamp-resultdir = FALSE
resultdir = $BADFS_IO500_RESULTDIR
verbosity = 1
scc = TRUE

[debug]
stonewall-time = $BADFS_IO500_STONEWALL

[ior-easy]
API = POSIX
transferSize = 1m
blockSize = $BADFS_IO500_IOR_EASY_BLOCK_SIZE
filePerProc = TRUE

[mdtest-easy]
n = $BADFS_IO500_MDTEST_N

[ior-hard]
segmentCount = $BADFS_IO500_IOR_HARD_SEGMENTS

[mdtest-hard]
n = $BADFS_IO500_MDTEST_N

[ior-rnd4K]
blockSize = 1048576

[ior-rnd1MB]
blockSize = 1048576
EOF
}

make_root() {
    local dest="$1"
    local role="$2"
    rm -rf "$dest"
    mkdir -p "$dest"/{bin,dev,etc,lib,proc,sys,tmp,run,data,badfs}
    cp "$WORKDIR/cargo-static/$TARGET/release/badfs-server" "$dest/bin/"
    cp "$WORKDIR/posix-bench" "$dest/bin/"
    cp "$WORKDIR/pgas-bench" "$dest/bin/"
    cp "$WORKDIR/init" "$dest/init"
    cp "$WORKDIR/cargo-dynamic/$TARGET/release/libbadfs_intercept.so" "$dest/lib/"
    if [[ "$BADFS_WORKLOAD" == "io500" ]]; then
        cp "$IO500_RISCV_DIR/io500" "$dest/bin/"
        write_io500_config "$dest/etc/io500.ini"
    fi
    cp "$SYSINT_BUILD/libsyscall_intercept.so.0.1.0" "$dest/lib/"
    ln -sf libsyscall_intercept.so.0.1.0 "$dest/lib/libsyscall_intercept.so.0"
    ln -sf libsyscall_intercept.so.0 "$dest/lib/libsyscall_intercept.so"
    copy_riscv_runtime_libs "$dest"
    find "$SYSINT_BUILD" -name 'libcapstone.so*' -type f -exec cp {} "$dest/lib/" \; 2>/dev/null || true
    cat >"$dest/etc/node.env" <<EOF
NODE_ROLE=$role
BADFS_BACKEND=$BADFS_BACKEND
BADFS_CXL_POOL_SIZE=$BADFS_CXL_POOL_SIZE
BADFS_CXL_WINDOW_BLOCKS=$BADFS_CXL_WINDOW_BLOCKS
BADFS_CXL_MAX_WINDOWS=$BADFS_CXL_MAX_WINDOWS
BADFS_SERVERS=10.0.2.2:$SERVER_FWD_PORT
BADFS_BASE_PATH=/badfs
BADFS_DISTRIBUTOR=simple
BADFS_WAL=$BADFS_WAL
BADFS_SNAPSHOT_EVERY=$BADFS_SNAPSHOT_EVERY
BADFS_FSYNC_ON_CLOSE=$BADFS_FSYNC_ON_CLOSE
BADFS_TRACK_OPEN_SET=$BADFS_TRACK_OPEN_SET
BADFS_BENCH_FILE_SIZE=$BADFS_BENCH_FILE_SIZE
BADFS_BENCH_BLOCK_SIZE=$BADFS_BENCH_BLOCK_SIZE
BADFS_BENCH_ITERATIONS=$BADFS_BENCH_ITERATIONS
BADFS_BENCH_PATH=$BADFS_BENCH_PATH
BADFS_WORKLOAD=$BADFS_WORKLOAD
BADFS_IO500_RESULTDIR=$BADFS_IO500_RESULTDIR
CXL_PGAS_MAP_SIZE=$CXL_PGAS_MAP_SIZE_BYTES
CXL_PGAS_OPS=$CXL_PGAS_OPS
CXL_PGAS_BYTES=$CXL_PGAS_BYTES
BADFS_STATS_INTERVAL_SECS=$BADFS_STATS_INTERVAL_SECS
BADFS_RUST_LOG=$BADFS_RUST_LOG
EOF
}

pack_initramfs() {
    local src="$1"
    local out="$2"
    (
        cd "$src"
        find . -print0 | cpio --null -o --format=newc --quiet | gzip -9 >"$out"
    )
}

start_cxlmemsim_server() {
    local server_bin="$CXLMEMSIM_ROOT/build/cxlmemsim_server"
    [[ -x "$server_bin" ]] || {
        echo "missing executable $server_bin" >&2
        exit 2
    }

    if [[ "$CXLMEMSIM_COMM_MODE" == "shm" ]] && pgrep -f "$server_bin" >/dev/null && [[ -e /dev/shm/cxlmemsim_comm ]]; then
        echo "==> Reusing existing cxlmemsim_server shm instance"
        return
    fi
    rm -f /dev/shm/cxlmemsim_comm "$CXLMEMSIM_PGAS_FILE"

    if [[ "$CXLMEMSIM_COMM_MODE" == "pgas" || "$CXLMEMSIM_COMM_MODE" == "pgas-shm" ]]; then
        echo "==> Starting CXLMemSim server in pgas-shm mode"
        CXL_TRANSPORT_MODE=shm "$server_bin" \
            --comm-mode pgas-shm \
            --pgas-shm-name "$CXLMEMSIM_PGAS_NAME" \
            --capacity "$CXL_SIZE_MB" \
            --topology "$CXLMEMSIM_TOPOLOGY" \
            >"$CXLMEMSIM_LOG" 2>&1 &
        CXLMEMSIM_PID=$!

        for _ in $(seq 1 100); do
            if [[ -e "$CXLMEMSIM_PGAS_FILE" ]]; then
                local actual_size
                actual_size="$(stat -c%s "$CXLMEMSIM_PGAS_FILE" 2>/dev/null || echo 0)"
                if [[ "$actual_size" != "$CXL_PGAS_SERVER_FILE_SIZE_BYTES" ]]; then
                    echo "warning: PGAS shm size is $actual_size bytes; expected server file size $CXL_PGAS_SERVER_FILE_SIZE_BYTES bytes" >&2
                fi
                truncate -s "$CXL_PGAS_MAP_SIZE_BYTES" "$CXLMEMSIM_PGAS_FILE"
                return
            fi
            if ! kill -0 "$CXLMEMSIM_PID" 2>/dev/null; then
                echo "cxlmemsim_server exited during startup" >&2
                tail -80 "$CXLMEMSIM_LOG" >&2 || true
                exit 1
            fi
            sleep 0.1
        done
        echo "timeout waiting for $CXLMEMSIM_PGAS_FILE" >&2
        tail -80 "$CXLMEMSIM_LOG" >&2 || true
        exit 1
    fi

    echo "==> Starting CXLMemSim server in shm mode"
    CXL_TRANSPORT_MODE=shm "$server_bin" \
        --comm-mode shm \
        --capacity "$CXL_SIZE_MB" \
        --topology "$CXLMEMSIM_TOPOLOGY" \
        >"$CXLMEMSIM_LOG" 2>&1 &
    CXLMEMSIM_PID=$!

    for _ in $(seq 1 100); do
        if [[ -e /dev/shm/cxlmemsim_comm ]]; then
            return
        fi
        if ! kill -0 "$CXLMEMSIM_PID" 2>/dev/null; then
            echo "cxlmemsim_server exited during startup" >&2
            tail -80 "$CXLMEMSIM_LOG" >&2 || true
            exit 1
        fi
        sleep 0.1
    done
    echo "timeout waiting for /dev/shm/cxlmemsim_comm" >&2
    tail -80 "$CXLMEMSIM_LOG" >&2 || true
    exit 1
}

stop_cxlmemsim_server() {
    if [[ -n "$CXLMEMSIM_PID" ]]; then
        kill "$CXLMEMSIM_PID" 2>/dev/null || true
        wait "$CXLMEMSIM_PID" 2>/dev/null || true
        CXLMEMSIM_PID=""
    fi
}

qemu_common_args() {
    local initrd="$1"
    shift
    "$QEMU" \
        -machine virt \
        -cpu rv64 \
        -smp "$QEMU_CPUS" \
        -m "$QEMU_MEMORY" \
        -nographic \
        -bios "$QEMU_BIOS" \
        -kernel "$QEMU_KERNEL" \
        -initrd "$initrd" \
        -no-reboot \
        -append "console=ttyS0 rdinit=/init panic=0" \
        -object "memory-backend-file,id=ivshmem0,share=on,mem-path=$CXL_SHM,size=$CXL_QEMU_MAP_SIZE" \
        -device "ivshmem-plain,memdev=ivshmem0" \
        "$@"
}

wait_for_server_port() {
    for _ in $(seq 1 300); do
        if ! kill -0 "$QEMU0_PID" 2>/dev/null; then
            echo "node0 exited before server port became ready" >&2
            tail -120 "$NODE0_LOG" >&2 || true
            exit 1
        fi
        if (echo >/dev/tcp/127.0.0.1/"$SERVER_FWD_PORT") >/dev/null 2>&1; then
            return
        fi
        sleep 0.2
    done
    echo "timeout waiting for node0 server on host port $SERVER_FWD_PORT" >&2
    tail -120 "$NODE0_LOG" >&2 || true
    exit 1
}

main() {
    need "$QEMU"
    need "$LINKER"
    need cmake
    need cargo
    need cpio
    need gzip
    mkdir -p "$WORKDIR"

    build_kernel
    build_libsyscall_intercept
    build_badfs
    build_io500
    write_posix_bench
    write_pgas_bench
    write_init
    make_root "$NODE0_DIR" server
    make_root "$NODE1_DIR" client
    pack_initramfs "$NODE0_DIR" "$NODE0_INITRAMFS"
    pack_initramfs "$NODE1_DIR" "$NODE1_INITRAMFS"

    if [[ "$CXLMEMSIM_COMM_MODE" == "pgas" || "$CXLMEMSIM_COMM_MODE" == "pgas-shm" ]]; then
        echo "==> Preparing PGAS CXL/ivshmem backing file: $CXL_SHM ($CXL_QEMU_MAP_SIZE bytes)"
        rm -f "$CXL_SHM"
    else
        echo "==> Preparing shared CXL/ivshmem backing file: $CXL_SHM (${CXL_SIZE_MB}M)"
        rm -f "$CXL_SHM"
        truncate -s "${CXL_SIZE_MB}M" "$CXL_SHM"
    fi
    start_cxlmemsim_server

    : >"$NODE0_LOG"
    : >"$NODE1_LOG"

    if [[ "$BADFS_WORKLOAD" != "pgas" ]] && (echo >/dev/tcp/127.0.0.1/"$SERVER_FWD_PORT") >/dev/null 2>&1; then
        echo "host TCP port $SERVER_FWD_PORT is already in use; set SERVER_FWD_PORT to a free port" >&2
        exit 1
    fi

    echo "==> Booting node0 server VM"
    if [[ "$BADFS_WORKLOAD" == "pgas" ]]; then
        qemu_common_args "$NODE0_INITRAMFS" \
            -netdev "user,id=net0" \
            -device "virtio-net-pci,netdev=net0" \
            >"$NODE0_LOG" 2>&1 &
    else
        qemu_common_args "$NODE0_INITRAMFS" \
            -netdev "user,id=net0,hostfwd=tcp::${SERVER_FWD_PORT}-:3345" \
            -device "virtio-net-pci,netdev=net0" \
            >"$NODE0_LOG" 2>&1 &
    fi
    QEMU0_PID=$!
    if [[ "$BADFS_WORKLOAD" == "pgas" ]]; then
        sleep 2
        echo "    node0 pid=$QEMU0_PID pgas idle"
    else
        wait_for_server_port
        echo "    node0 pid=$QEMU0_PID hostfwd=:$SERVER_FWD_PORT -> guest :3345"
    fi

    echo "==> Booting node1 client VM and running benchmark"
    set +e
    qemu_common_args "$NODE1_INITRAMFS" \
        -netdev "user,id=net0" \
        -device "virtio-net-pci,netdev=net0" \
        >"$NODE1_LOG" 2>&1 &
    QEMU1_PID=$!
    wait "$QEMU1_PID"
    local node1_rc=$?
    set -e
    if [[ "$BADFS_STATS_INTERVAL_SECS" =~ ^[1-9][0-9]*$ ]]; then
        sleep "$BADFS_STATS_INTERVAL_SECS"
    fi
    stop_cxlmemsim_server

    echo
    echo "==> node1 benchmark output"
    rg -n "badfs_posix_bench|cxlmemsim_pgas_bench|IO500 version|\\[RESULT\\]|\\[SCORE \\]|benchmark exited|ERROR|error|panic|FATAL|no ivshmem|cannot reach|failed" "$NODE1_LOG" || tail -120 "$NODE1_LOG"
    echo
    echo "==> node0 BadFS stats"
    rg -n "badfs server stats|error|panic" "$NODE0_LOG" || tail -120 "$NODE0_LOG"
    echo
    echo "==> CXLMemSim server stats"
    rg -n "Server Statistics|Total Reads|Total Writes|Atomic FAA|Atomic CAS|Fences|PGAS_|error|panic" "$CXLMEMSIM_LOG" || tail -120 "$CXLMEMSIM_LOG"
    echo
    echo "==> Logs"
    echo "    CXLMemSim: $CXLMEMSIM_LOG"
    echo "    node0:     $NODE0_LOG"
    echo "    node1:     $NODE1_LOG"

    if [[ "$KEEP_VMS" != "1" && -n "$QEMU0_PID" ]]; then
        kill "$QEMU0_PID" 2>/dev/null || true
        wait "$QEMU0_PID" 2>/dev/null || true
        QEMU0_PID=""
    fi

    exit "$node1_rc"
}

main "$@"
