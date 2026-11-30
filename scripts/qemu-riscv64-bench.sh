#!/usr/bin/env bash
set -euo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/legofs-env-compat.sh"

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TARGET="${TARGET:-riscv64gc-unknown-linux-gnu}"
QEMU="${QEMU:-qemu-system-riscv64}"
QEMU_KERNEL="${QEMU_KERNEL:-}"
QEMU_BIOS="${QEMU_BIOS:-default}"
QEMU_CPUS="${QEMU_CPUS:-2}"
QEMU_MEMORY="${QEMU_MEMORY:-2G}"
WORKDIR="${WORKDIR:-$ROOT/target/qemu-riscv64-bench}"
INITRAMFS_DIR="$WORKDIR/initramfs"
INITRAMFS="$WORKDIR/initramfs.cpio.gz"
LINKER="${CARGO_TARGET_RISCV64GC_UNKNOWN_LINUX_GNU_LINKER:-riscv64-linux-gnu-gcc}"
RUSTFLAGS_EXTRA="${RUSTFLAGS_EXTRA:--C target-feature=+crt-static}"
LEGOFS_SERVER_ADDR="${LEGOFS_SERVER_ADDR:-127.0.0.1:3345}"
LEGOFS_SERVERS="${LEGOFS_SERVERS:-127.0.0.1:3345}"
LEGOFS_BASE_PATH="${LEGOFS_BASE_PATH:-/storage/io500-test}"
LEGOFS_BENCH_FILE_SIZE="${LEGOFS_BENCH_FILE_SIZE:-67108864}"
LEGOFS_BENCH_BLOCK_SIZE="${LEGOFS_BENCH_BLOCK_SIZE:-1048576}"
LEGOFS_BENCH_ITERATIONS="${LEGOFS_BENCH_ITERATIONS:-3}"
LEGOFS_BENCH_PATH="${LEGOFS_BENCH_PATH:-/bench.dat}"

if [[ -z "$QEMU_KERNEL" ]]; then
    cat >&2 <<'EOF'
QEMU_KERNEL is required.

Point it at a RISC-V Linux kernel Image, for example:
  QEMU_KERNEL=/path/to/riscv64/Image scripts/qemu-riscv64-bench.sh

This host has qemu-system-riscv64 and OpenSBI, but no RISC-V Linux kernel image
was found in the usual project paths.
EOF
    exit 2
fi

command -v "$QEMU" >/dev/null
command -v "$LINKER" >/dev/null

export CARGO_TARGET_RISCV64GC_UNKNOWN_LINUX_GNU_LINKER="$LINKER"
export RUSTFLAGS="$RUSTFLAGS_EXTRA ${RUSTFLAGS:-}"

cargo build --release --target "$TARGET" -p legofs-server -p legofs-bench

rm -rf "$INITRAMFS_DIR"
mkdir -p "$INITRAMFS_DIR"/{bin,dev,etc,proc,sys,tmp,storage/io500-test}
cp "$ROOT/target/$TARGET/release/legofs-server" "$INITRAMFS_DIR/bin/"
cp "$ROOT/target/$TARGET/release/legofs-bench" "$INITRAMFS_DIR/bin/"

cat >"$INITRAMFS_DIR/etc/legofs-bench.env" <<EOF
LEGOFS_SERVER_ADDR=$LEGOFS_SERVER_ADDR
LEGOFS_SERVERS=$LEGOFS_SERVERS
LEGOFS_BASE_PATH=$LEGOFS_BASE_PATH
LEGOFS_BENCH_FILE_SIZE=$LEGOFS_BENCH_FILE_SIZE
LEGOFS_BENCH_BLOCK_SIZE=$LEGOFS_BENCH_BLOCK_SIZE
LEGOFS_BENCH_ITERATIONS=$LEGOFS_BENCH_ITERATIONS
LEGOFS_BENCH_PATH=$LEGOFS_BENCH_PATH
EOF

cat >"$WORKDIR/init.c" <<'EOF'
#include <arpa/inet.h>
#include <errno.h>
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

#define ENV_FILE "/etc/legofs-bench.env"

static void mkdir_p(const char *path)
{
    if (mkdir(path, 0755) < 0 && errno != EEXIST) {
        perror(path);
    }
}

static void mount_optional(const char *source, const char *target, const char *type)
{
    if (mount(source, target, type, 0, NULL) < 0 && errno != EBUSY) {
        perror(target);
    }
}

static void sleep_ms(long ms)
{
    struct timespec ts = {
        .tv_sec = ms / 1000,
        .tv_nsec = (ms % 1000) * 1000000L,
    };
    while (nanosleep(&ts, &ts) < 0 && errno == EINTR) {
    }
}

static void load_env_file(void)
{
    FILE *file = fopen(ENV_FILE, "r");
    if (file == NULL) {
        perror(ENV_FILE);
        return;
    }

    char line[4096];
    while (fgets(line, sizeof(line), file) != NULL) {
        char *newline = strchr(line, '\n');
        if (newline != NULL) {
            *newline = '\0';
        }
        if (line[0] == '\0' || line[0] == '#') {
            continue;
        }

        char *equals = strchr(line, '=');
        if (equals == NULL) {
            continue;
        }
        *equals = '\0';
        if (setenv(line, equals + 1, 1) < 0) {
            perror("setenv");
        }
    }

    fclose(file);
}

static void configure_loopback(void)
{
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        perror("socket(AF_INET)");
        return;
    }

    struct ifreq ifr;
    memset(&ifr, 0, sizeof(ifr));
    snprintf(ifr.ifr_name, sizeof(ifr.ifr_name), "lo");

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) == 1) {
        memcpy(&ifr.ifr_addr, &addr, sizeof(addr));
        if (ioctl(fd, SIOCSIFADDR, &ifr) < 0) {
            perror("SIOCSIFADDR lo");
        }
    }

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    if (inet_pton(AF_INET, "255.0.0.0", &addr.sin_addr) == 1) {
        memcpy(&ifr.ifr_netmask, &addr, sizeof(addr));
        if (ioctl(fd, SIOCSIFNETMASK, &ifr) < 0) {
            perror("SIOCSIFNETMASK lo");
        }
    }

    if (ioctl(fd, SIOCGIFFLAGS, &ifr) < 0) {
        perror("SIOCGIFFLAGS lo");
    } else {
        ifr.ifr_flags |= IFF_UP | IFF_RUNNING | IFF_LOOPBACK;
        if (ioctl(fd, SIOCSIFFLAGS, &ifr) < 0) {
            perror("SIOCSIFFLAGS lo");
        }
    }

    close(fd);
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

int main(void)
{
    printf("legofs qemu-riscv64 init: preparing guest\n");

    mkdir_p("/proc");
    mkdir_p("/sys");
    mkdir_p("/dev");
    mkdir_p("/tmp");
    mkdir_p("/storage");
    mkdir_p("/storage/io500-test");
    mount_optional("proc", "/proc", "proc");
    mount_optional("sysfs", "/sys", "sysfs");
    mount_optional("devtmpfs", "/dev", "devtmpfs");
    configure_loopback();
    load_env_file();

    pid_t server_pid = spawn("/bin/legofs-server");
    if (server_pid < 0) {
        return 127;
    }

    sleep_ms(2000);

    pid_t bench_pid = spawn("/bin/legofs-bench");
    int status = 127;
    if (bench_pid >= 0 && waitpid(bench_pid, &status, 0) < 0) {
        perror("waitpid legofs-bench");
        status = 127;
    }

    if (server_pid > 0) {
        kill(server_pid, SIGTERM);
        sleep_ms(500);
        if (waitpid(server_pid, NULL, WNOHANG) == 0) {
            kill(server_pid, SIGKILL);
            waitpid(server_pid, NULL, 0);
        }
    }

    sync();
    printf("legofs qemu-riscv64 init: benchmark finished, powering off\n");
    fflush(stdout);
    reboot(RB_POWER_OFF);
    perror("reboot(RB_POWER_OFF)");

    if (WIFEXITED(status)) {
        return WEXITSTATUS(status);
    }
    return 128;
}
EOF

"$LINKER" -static -O2 "$WORKDIR/init.c" -o "$INITRAMFS_DIR/init"

(
    cd "$INITRAMFS_DIR"
    find . -print0 | cpio --null -ov --format=newc | gzip -9 >"$INITRAMFS"
)

exec "$QEMU" \
    -machine virt \
    -cpu rv64 \
    -smp "$QEMU_CPUS" \
    -m "$QEMU_MEMORY" \
    -nographic \
    -bios "$QEMU_BIOS" \
    -kernel "$QEMU_KERNEL" \
    -initrd "$INITRAMFS" \
    -no-reboot \
    -append "console=ttyS0 rdinit=/init panic=0"
