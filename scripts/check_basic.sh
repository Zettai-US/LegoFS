#!/usr/bin/env bash

set -euo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/legofs-env-compat.sh"

usage() {
    cat <<'EOF'
Usage: check_basic.sh [--help]

Run a minimal single-server LegoFS check with sequential fsync and fdatasync.
The fixed run directory and all generated data are removed on exit.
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

readonly RUN_ROOT=${LEGOFS_RUN_ROOT:-$WORK_ROOT/legofs-basic-check}
readonly LOCK_DIR=${RUN_ROOT}.lock
readonly SERVER_ADDR=127.0.0.1:3345
readonly SERVER_BIN=$CARGO_TARGET_DIR/release/legofs-server
readonly INTERCEPT_SO=$CARGO_TARGET_DIR/release/liblegofs_intercept.so
readonly CLIENT_SRC=$RUN_ROOT/fsync_check.c
readonly CLIENT_BIN=$RUN_ROOT/fsync_check
readonly SERVER_LOG=$RUN_ROOT/server.log
readonly POOL_FILE=$RUN_ROOT/pool0.bin
readonly BASE_PATH=$RUN_ROOT/legofs
readonly DATA_DIR=$RUN_ROOT/server-0
readonly RELEASE_DIR=$CARGO_TARGET_DIR/release
readonly WINDOW_BLOCKS=1
readonly MAX_WINDOWS=32
readonly DESCRIPTOR_COUNT=$((WINDOW_BLOCKS * MAX_WINDOWS * 256))
readonly HEADER_BYTES=$(( ((4096 + DESCRIPTOR_COUNT * 32 + 4095) / 4096) * 4096 ))
readonly POOL_SIZE=$((HEADER_BYTES + WINDOW_BLOCKS * MAX_WINDOWS * 1024 * 1024))

SERVER_PID=
LOCK_HELD=0
RUN_ROOT_OWNED=0

fail() {
    printf 'check_basic=FAIL reason=%s\n' "$*" >&2
    if [[ -s "$SERVER_LOG" ]]; then
        tail -n 40 "$SERVER_LOG" >&2
    fi
    exit 1
}

stop_server() {
    if [[ -n "$SERVER_PID" ]]; then
        kill "$SERVER_PID" >/dev/null 2>&1 || true
        wait "$SERVER_PID" >/dev/null 2>&1 || true
        SERVER_PID=
    fi
}

cleanup() {
    local rc=$?
    trap - EXIT
    set +e
    stop_server
    if (( RUN_ROOT_OWNED )); then
        rm -rf -- "$RUN_ROOT"
    fi
    if (( LOCK_HELD )); then
        rmdir "$LOCK_DIR" >/dev/null 2>&1 || true
    fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

[[ "$(uname -m)" == riscv64 ]] || fail "expected riscv64, got $(uname -m)"
[[ -x "$SERVER_BIN" ]] || fail "missing server: $SERVER_BIN"
[[ -f "$INTERCEPT_SO" ]] || fail "missing preload library: $INTERCEPT_SO"
command -v cc >/dev/null || fail "C compiler is not available"
command -v fallocate >/dev/null || fail "fallocate is not available"
command -v od >/dev/null || fail "od is not available"
command -v readelf >/dev/null || fail "readelf is not available"

CLIENT_LOADER_ENV=()
INTERCEPT_BACKEND=libc
if readelf -d "$INTERCEPT_SO" | grep -q 'libsyscall_intercept.so.0'; then
    INTERCEPT_BACKEND=syscall
    [[ -e "$RELEASE_DIR/libsyscall_intercept.so.0" ]] ||
        fail "missing syscall-intercept loader name"
    [[ -f "$RELEASE_DIR/libsyscall_intercept.so.0.1.0" ]] ||
        fail "missing syscall-intercept companion library"
    CLIENT_LOADER_ENV+=("LD_LIBRARY_PATH=$RELEASE_DIR${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}")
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

mkdir "$LOCK_DIR" 2>/dev/null || fail "another basic check may be running: $LOCK_DIR"
LOCK_HELD=1
RUN_ROOT_OWNED=1
rm -rf -- "$RUN_ROOT"
mkdir -p "$RUN_ROOT" "$BASE_PATH" "$DATA_DIR"

cat >"$CLIENT_SRC" <<'EOF'
#define _GNU_SOURCE
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/statfs.h>
#include <sys/statvfs.h>
#include <unistd.h>

#define EXPECTED_BLOCK_SIZE 4096ULL
#define EXPECTED_BLOCKS 8192ULL
#define EXPECTED_NAME_MAX 255ULL
#define SMALL_FILE_COUNT 256
#define SMALL_FILE_SIZE 3901

static int run_sync(const char *mode, const char *path) {
    static const char payload[] = "legofs-basic-check\n";
    int fd = open(path, O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (fd < 0) {
        perror("open");
        return 2;
    }
    ssize_t written = write(fd, payload, sizeof(payload) - 1);
    if (written != (ssize_t)(sizeof(payload) - 1)) {
        perror("write");
        close(fd);
        return 3;
    }
    errno = 0;
    int sync_rc = strcmp(mode, "fdatasync") == 0 ? fdatasync(fd) : fsync(fd);
    int sync_errno = errno;
    errno = 0;
    int close_rc = close(fd);
    int close_errno = errno;
    printf("mode=%s sync_rc=%d sync_errno=%d close_rc=%d close_errno=%d\n",
           mode, sync_rc, sync_errno, close_rc, close_errno);
    return sync_rc == 0 && close_rc == 0 ? 0 : 1;
}

static int report_capacity(const char *api, int rc, int error,
                           unsigned long long block_size,
                           unsigned long long blocks,
                           unsigned long long name_max) {
    printf("api=%s rc=%d errno=%d bsize=%llu blocks=%llu namemax=%llu\n",
           api, rc, error, block_size, blocks, name_max);
    return rc == 0 && block_size == EXPECTED_BLOCK_SIZE &&
                   blocks == EXPECTED_BLOCKS && name_max == EXPECTED_NAME_MAX
               ? 0
               : 1;
}

static int run_capacity(const char *base_path) {
    int failed = 0;
    char file_path[4096];
    int length = snprintf(file_path, sizeof(file_path), "%s/statfs.bin", base_path);
    if (length < 0 || (size_t)length >= sizeof(file_path)) {
        fprintf(stderr, "statfs path is too long\n");
        return 2;
    }

    int fd = open(file_path, O_CREAT | O_TRUNC | O_RDWR, 0644);
    if (fd < 0) {
        perror("open statfs file");
        return 3;
    }

    struct statfs s = {0};
    errno = 0;
    int rc = statfs(base_path, &s);
    failed |= report_capacity("statfs", rc, errno, s.f_bsize, s.f_blocks, s.f_namelen);

    struct statfs64 s64 = {0};
    errno = 0;
    rc = statfs64(base_path, &s64);
    failed |= report_capacity("statfs64", rc, errno, s64.f_bsize, s64.f_blocks, s64.f_namelen);

    struct statvfs v = {0};
    errno = 0;
    rc = statvfs(base_path, &v);
    failed |= report_capacity("statvfs", rc, errno, v.f_bsize, v.f_blocks, v.f_namemax);

    struct statvfs64 v64 = {0};
    errno = 0;
    rc = statvfs64(base_path, &v64);
    failed |= report_capacity("statvfs64", rc, errno, v64.f_bsize, v64.f_blocks, v64.f_namemax);

    memset(&s, 0, sizeof(s));
    errno = 0;
    rc = fstatfs(fd, &s);
    failed |= report_capacity("fstatfs", rc, errno, s.f_bsize, s.f_blocks, s.f_namelen);

    memset(&s64, 0, sizeof(s64));
    errno = 0;
    rc = fstatfs64(fd, &s64);
    failed |= report_capacity("fstatfs64", rc, errno, s64.f_bsize, s64.f_blocks, s64.f_namelen);

    memset(&v, 0, sizeof(v));
    errno = 0;
    rc = fstatvfs(fd, &v);
    failed |= report_capacity("fstatvfs", rc, errno, v.f_bsize, v.f_blocks, v.f_namemax);

    memset(&v64, 0, sizeof(v64));
    errno = 0;
    rc = fstatvfs64(fd, &v64);
    failed |= report_capacity("fstatvfs64", rc, errno, v64.f_bsize, v64.f_blocks, v64.f_namemax);

    if (close(fd) != 0) {
        perror("close statfs file");
        failed = 1;
    }
    if (failed) {
        printf("statfs_check=FAIL\n");
        return 1;
    }
    printf("statfs_check=PASS\n");
    return 0;
}

static int run_small_files(const char *base_path, int remove_only) {
    char path[4096];
    char payload[SMALL_FILE_SIZE];
    memset(payload, 'x', sizeof(payload));

    for (int index = 0; index < SMALL_FILE_COUNT; ++index) {
        int length = snprintf(path, sizeof(path), "%s/small-%03d.bin", base_path, index);
        if (length < 0 || (size_t)length >= sizeof(path)) {
            fprintf(stderr, "small-file path is too long\n");
            return 2;
        }
        if (remove_only) {
            if (unlink(path) != 0) {
                perror("unlink small file");
                return 3;
            }
            continue;
        }
        int fd = open(path, O_CREAT | O_TRUNC | O_WRONLY, 0644);
        if (fd < 0) {
            perror("open small file");
            return 4;
        }
        ssize_t written = write(fd, payload, sizeof(payload));
        if (written != (ssize_t)sizeof(payload)) {
            perror("write small file");
            close(fd);
            return 5;
        }
        if (close(fd) != 0) {
            perror("close small file");
            return 6;
        }
    }
    printf("small_files=%s count=%d bytes_per_file=%d\n",
           remove_only ? "deleted" : "created", SMALL_FILE_COUNT, SMALL_FILE_SIZE);
    return 0;
}

static int run_directory(const char *base_path) {
    char directory_path[4096];
    char file_path[4096];
    char resolved[PATH_MAX];
    int length = snprintf(directory_path, sizeof(directory_path),
                          "%s/directory-check", base_path);
    if (length < 0 || (size_t)length >= sizeof(directory_path)) {
        fprintf(stderr, "directory path is too long\n");
        return 2;
    }
    length = snprintf(file_path, sizeof(file_path), "%s/payload.bin", directory_path);
    if (length < 0 || (size_t)length >= sizeof(file_path)) {
        fprintf(stderr, "directory file path is too long\n");
        return 3;
    }

    if (mkdir(directory_path, 0755) != 0) {
        perror("mkdir directory check");
        return 4;
    }
    int fd = open(file_path, O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (fd < 0) {
        perror("open directory payload");
        return 5;
    }
    if (write(fd, "directory-check\n", 16) != 16 || close(fd) != 0) {
        perror("write/close directory payload");
        return 6;
    }

    errno = 0;
    if (realpath(directory_path, resolved) == NULL) {
        perror("realpath directory check");
        return 7;
    }
    if (strcmp(resolved, directory_path) != 0) {
        fprintf(stderr, "realpath mismatch: expected %s got %s\n",
                directory_path, resolved);
        return 8;
    }

    DIR *directory = opendir(directory_path);
    if (directory == NULL) {
        perror("opendir directory check");
        return 9;
    }
    int directory_fd = dirfd(directory);
    if (directory_fd < 0) {
        perror("dirfd directory check");
        closedir(directory);
        return 10;
    }
    int found = 0;
    struct dirent *entry;
    while ((entry = readdir(directory)) != NULL) {
        if (strcmp(entry->d_name, "payload.bin") == 0) {
            struct stat statbuf = {0};
            if (fstatat(directory_fd, entry->d_name, &statbuf, 0) != 0) {
                perror("fstatat directory payload");
                closedir(directory);
                return 11;
            }
            if (statbuf.st_size != 16) {
                fprintf(stderr, "directory payload size mismatch: %lld\n",
                        (long long)statbuf.st_size);
                closedir(directory);
                return 12;
            }
            found = 1;
        }
    }
    if (closedir(directory) != 0) {
        perror("closedir directory check");
        return 13;
    }
    if (!found) {
        fprintf(stderr, "readdir did not return payload.bin\n");
        return 14;
    }
    if (unlink(file_path) != 0 || rmdir(directory_path) != 0) {
        perror("directory check cleanup");
        return 15;
    }
    printf("directory_check=PASS realpath=%s entry=payload.bin size=16\n", resolved);
    return 0;
}

int main(int argc, char **argv) {
    if (argc != 3) {
        fprintf(stderr, "usage: %s fsync|fdatasync|statfs|directory|smallfiles|smallfiles-delete PATH\n", argv[0]);
        return 64;
    }
    if (strcmp(argv[1], "statfs") == 0) {
        return run_capacity(argv[2]);
    }
    if (strcmp(argv[1], "smallfiles") == 0) {
        return run_small_files(argv[2], 0);
    }
    if (strcmp(argv[1], "smallfiles-delete") == 0) {
        return run_small_files(argv[2], 1);
    }
    if (strcmp(argv[1], "directory") == 0) {
        return run_directory(argv[2]);
    }
    if (strcmp(argv[1], "fsync") != 0 && strcmp(argv[1], "fdatasync") != 0) {
        fprintf(stderr, "usage: %s fsync|fdatasync|statfs|directory|smallfiles|smallfiles-delete PATH\n", argv[0]);
        return 64;
    }
    return run_sync(argv[1], argv[2]);
}
EOF

cc -O2 -Wall -Wextra "$CLIENT_SRC" -o "$CLIENT_BIN"
fallocate -l "$POOL_SIZE" "$POOL_FILE"

LEGOFS_BACKEND=cxl \
LEGOFS_CXL_DEVICE="$POOL_FILE" \
LEGOFS_CXL_POOL_SIZE="$POOL_SIZE" \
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
    if ! kill -0 "$SERVER_PID" >/dev/null 2>&1; then
        fail "server exited before becoming ready"
    fi
    if timeout 1 bash -c "cat < /dev/null > /dev/tcp/${SERVER_ADDR%:*}/${SERVER_ADDR##*:}" 2>/dev/null; then
        ready=1
        break
    fi
    sleep 0.1
done
(( ready )) || fail "server did not listen on $SERVER_ADDR"

run_client() {
    local mode=$1
    local path=$BASE_PATH/$mode.bin
    if [[ "$mode" == statfs ]]; then
        path=$BASE_PATH
    elif [[ "$mode" == directory || "$mode" == smallfiles || "$mode" == smallfiles-delete ]]; then
        path=$BASE_PATH
    fi
    sudo env \
        "${CLIENT_LOADER_ENV[@]}" \
        LEGOFS_SERVERS="$SERVER_ADDR" \
        LEGOFS_BASE_PATH="$BASE_PATH" \
        RUST_LOG=warn,tarpc::client=error \
        LD_PRELOAD="$INTERCEPT_SO" \
        "$CLIENT_BIN" "$mode" "$path"
}

printf 'server=%s\n' "$SERVER_ADDR"
printf 'intercept_backend=%s\n' "$INTERCEPT_BACKEND"
printf 'run_root=%s\n' "$RUN_ROOT"
printf 'pool_bytes=%s\n' "$POOL_SIZE"
run_client fsync || fail "fsync client failed"
run_client fdatasync || fail "fdatasync client failed"
run_client statfs || fail "statfs/statvfs validation failed"
run_client directory || fail "realpath/directory traversal validation failed"

read_pool_counter() {
    local offset=$1
    od -An -tu8 -j "$offset" -N 8 "$POOL_FILE" | tr -d '[:space:]'
}

assert_pool_counters() {
    local expected_pages=$1
    local expected_extents=$2
    local allocated_pages live_extents
    allocated_pages=$(read_pool_counter 56)
    live_extents=$(read_pool_counter 64)
    printf 'allocated_pages=%s live_extents=%s\n' "$allocated_pages" "$live_extents"
    [[ "$allocated_pages" == "$expected_pages" ]] || fail "expected $expected_pages allocated pages, got $allocated_pages"
    [[ "$live_extents" == "$expected_extents" ]] || fail "expected $expected_extents live extents, got $live_extents"
}

run_client smallfiles || fail "small-file create check failed"
assert_pool_counters 258 258
run_client smallfiles-delete || fail "small-file delete check failed"
assert_pool_counters 2 2
run_client smallfiles || fail "small-file reuse check failed"
assert_pool_counters 258 258
run_client smallfiles-delete || fail "small-file reuse cleanup failed"
assert_pool_counters 2 2

stop_server
if grep -Eiq 'panic|pool exhausted' "$SERVER_LOG"; then
    fail "server reported panic or pool exhaustion"
fi

printf '%s\n' 'check_basic=PASS'
