#!/usr/bin/env bash
#
# Cross-build IO500 for a single RISC-V rank using a tiny MPI shim. This is
# intended for QEMU smoke testing when no RISC-V OpenMPI/MPICH toolchain is
# installed. It is not a replacement for a real multi-rank MPI build.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IO500_SRC="${IO500_SRC:-/tmp/io500-src}"
OUT_DIR="${OUT_DIR:-$ROOT/target/io500-riscv64-single}"
TARGET="${TARGET:-riscv64gc-unknown-linux-gnu}"
LINKER="${CARGO_TARGET_RISCV64GC_UNKNOWN_LINUX_GNU_LINKER:-riscv64-linux-gnu-gcc}"
CROSS_COMPILE="${CROSS_COMPILE:-riscv64-linux-gnu-}"
AR_CMD="${AR_CMD:-${CROSS_COMPILE}ar}"
JOBS="${JOBS:-$(nproc 2>/dev/null || echo 4)}"

BUILD_SRC="$OUT_DIR/io500-src"
FAKEMPI_BUILD="$OUT_DIR/fakempi"
MPICC="$OUT_DIR/mpicc-riscv"

[[ -d "$IO500_SRC" ]] || {
    echo "missing IO500 source tree: $IO500_SRC" >&2
    exit 2
}
[[ -x "$IO500_SRC/build/ior/configure" ]] || {
    echo "IO500 source is not prepared: missing $IO500_SRC/build/ior/configure" >&2
    echo "prepare/build the IO500 checkout first, or set IO500_SRC to a prepared tree" >&2
    exit 2
}
[[ -x "$IO500_SRC/build/pfind/compile.sh" ]] || {
    echo "IO500 source is not prepared: missing $IO500_SRC/build/pfind/compile.sh" >&2
    exit 2
}

mkdir -p "$OUT_DIR" "$FAKEMPI_BUILD"
cp "$ROOT/scripts/io500-fakempi/mpi.h" "$FAKEMPI_BUILD/"
cp "$ROOT/scripts/io500-fakempi/fake_mpi_link.c" "$FAKEMPI_BUILD/"
"$LINKER" -c "$FAKEMPI_BUILD/fake_mpi_link.c" -o "$FAKEMPI_BUILD/fake_mpi_link.o"
"$AR_CMD" rcs "$FAKEMPI_BUILD/libmpi.a" "$FAKEMPI_BUILD/fake_mpi_link.o"

cat >"$MPICC" <<EOF
#!/usr/bin/env bash
set -euo pipefail
exec "$LINKER" -I"$FAKEMPI_BUILD" "\$@" -L"$FAKEMPI_BUILD" -lmpi
EOF
chmod +x "$MPICC"

if [[ ! -d "$BUILD_SRC" || "${IO500_RISCV_FORCE_REBUILD:-0}" == "1" ]]; then
    rm -rf "$BUILD_SRC"
    cp -a "$IO500_SRC" "$BUILD_SRC"
fi

echo "==> Building RISC-V IO500 single-rank tree in $BUILD_SRC"

(
    cd "$BUILD_SRC/build/ior"
    make distclean >/dev/null 2>&1 || true
    ./configure \
        --host=riscv64-linux-gnu \
        CC="$MPICC" \
        MPICC="$MPICC" \
        --with-mpiio=no \
        --without-cuda \
        --without-gpuDirect \
        --prefix="$BUILD_SRC" \
        >/dev/null
    make -C src -j"$JOBS" install >/dev/null
)

(
    cd "$BUILD_SRC/build/pfind"
    if [[ -d lz4/lib ]]; then
        make -C lz4/lib CC="$LINKER" clean >/dev/null
        make -C lz4/lib CC="$LINKER" liblz4.a >/dev/null
    fi
    CC="$MPICC" ./compile.sh >/dev/null
)

(
    cd "$BUILD_SRC"
    make clean >/dev/null 2>&1 || true
    make -j"$JOBS" CC="$MPICC" AR="$AR_CMD" >/dev/null
)

file "$BUILD_SRC/io500"
echo "$BUILD_SRC"
