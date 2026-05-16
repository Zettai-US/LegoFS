#!/usr/bin/env bash
set -euo pipefail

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
BADFS_SERVER_ADDR="${BADFS_SERVER_ADDR:-127.0.0.1:3345}"
BADFS_SERVERS="${BADFS_SERVERS:-127.0.0.1:3345}"
BADFS_BASE_PATH="${BADFS_BASE_PATH:-/storage/io500-test}"
BADFS_BENCH_FILE_SIZE="${BADFS_BENCH_FILE_SIZE:-67108864}"
BADFS_BENCH_BLOCK_SIZE="${BADFS_BENCH_BLOCK_SIZE:-1048576}"
BADFS_BENCH_ITERATIONS="${BADFS_BENCH_ITERATIONS:-3}"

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

cargo build --release --target "$TARGET" -p badfs-server -p badfs-bench

rm -rf "$INITRAMFS_DIR"
mkdir -p "$INITRAMFS_DIR"/{bin,dev,proc,sys,tmp,storage/io500-test}
cp "$ROOT/target/$TARGET/release/badfs-server" "$INITRAMFS_DIR/bin/"
cp "$ROOT/target/$TARGET/release/badfs-bench" "$INITRAMFS_DIR/bin/"

cat >"$INITRAMFS_DIR/init" <<EOF
#!/bin/sh
set -eu
mount -t proc proc /proc || true
mount -t sysfs sysfs /sys || true
mount -t devtmpfs devtmpfs /dev || true
mkdir -p /storage/io500-test

export BADFS_SERVER_ADDR="$BADFS_SERVER_ADDR"
export BADFS_SERVERS="$BADFS_SERVERS"
export BADFS_BASE_PATH="$BADFS_BASE_PATH"
export BADFS_BENCH_FILE_SIZE="$BADFS_BENCH_FILE_SIZE"
export BADFS_BENCH_BLOCK_SIZE="$BADFS_BENCH_BLOCK_SIZE"
export BADFS_BENCH_ITERATIONS="$BADFS_BENCH_ITERATIONS"

/bin/badfs-server &
server_pid=\$!
sleep 2
/bin/badfs-bench
status=$?
kill "\$server_pid" 2>/dev/null || true
sync || true
poweroff -f || reboot -f || exit "\$status"
EOF
chmod +x "$INITRAMFS_DIR/init"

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
    -append "console=ttyS0 rdinit=/init panic=-1"
