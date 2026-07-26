#!/usr/bin/env bash

set -euo pipefail

readonly SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
readonly LOCK_FILE=$SCRIPT_DIR/syscall-intercept-riscv.lock
readonly PATCH_DIR=$SCRIPT_DIR/patches/syscall-intercept-riscv

# shellcheck source=syscall-intercept-riscv.lock
source "$LOCK_FILE"

usage() {
    cat <<'EOF'
Usage: build-syscall-intercept-riscv.sh [--prepare-only|--verify-only|--help]

Validate, patch, and build the pinned alpha-unito RISC-V syscall interceptor.

Environment:
  SYSINT_ROOT             Pinned source checkout or manifested source tree
  SYSINT_CAPSTONE_MIRROR  Persistent Git mirror containing CAPSTONE_COMMIT
  SYSINT_BUILD_ROOT       Owned source-copy and build root
  SYSINT_JOBS             Build jobs (default: 2)
  RISCV_CC                RISC-V C compiler
  LDFLAGS                 linker flags (default on riscv64: -fuse-ld=bfd)
EOF
}

MODE=build
case "${1:-}" in
    "") ;;
    --prepare-only) MODE=prepare ;;
    --verify-only) MODE=verify ;;
    -h|--help)
        usage
        exit 0
        ;;
    *)
        usage >&2
        exit 64
        ;;
esac

readonly SOURCE_ROOT=${SYSINT_ROOT:-$SCRIPT_DIR/../../syscall_intercept-riscv}
readonly BUILD_ROOT=${SYSINT_BUILD_ROOT:-$SCRIPT_DIR/../.worktmp/syscall-intercept-riscv}
readonly SOURCE_COPY=${SYSINT_SOURCE_COPY:-$BUILD_ROOT/source}
readonly BUILD_DIR=${SYSINT_BUILD_DIR:-$BUILD_ROOT/build}
readonly MANIFEST=$BUILD_ROOT/manifest.txt
readonly CAPSTONE_MIRROR=${SYSINT_CAPSTONE_MIRROR:-}
SYSINT_JOBS=${SYSINT_JOBS:-2}
LDFLAGS=${LDFLAGS:--fuse-ld=bfd}
export LDFLAGS
SOURCE_KIND=
SOURCE_REAL=
CAPSTONE_MIRROR_REAL=

fail() {
    printf 'syscall_intercept_build=FAIL reason=%s\n' "$*" >&2
    exit 1
}

manifest_value() {
    local key=$1
    local manifest=$2
    awk -F= -v key="$key" '$1 == key { count++; value = substr($0, index($0, "=") + 1) } END { if (count == 1) print value; else exit 1 }' "$manifest"
}

validate_source() {
    local actual_repository actual_commit manifest source_git_root
    SOURCE_REAL=$(cd "$SOURCE_ROOT" && pwd -P)
    source_git_root=$(git -c "safe.directory=$SOURCE_REAL" -C "$SOURCE_REAL" \
        rev-parse --show-toplevel 2>/dev/null || true)
    if [[ -n "$source_git_root" && "$source_git_root" == "$SOURCE_REAL" ]]; then
        SOURCE_KIND=git
        actual_repository=$(git -c "safe.directory=$SOURCE_REAL" -C "$SOURCE_REAL" \
            remote get-url origin 2>/dev/null) ||
            fail "source has no origin remote: $SOURCE_ROOT"
        actual_commit=$(git -c "safe.directory=$SOURCE_REAL" -C "$SOURCE_REAL" \
            rev-parse HEAD)
    else
        SOURCE_KIND=manifest
        manifest=$SOURCE_REAL/.badfs-source-manifest
        [[ -f "$manifest" ]] ||
            fail "source needs .git or .badfs-source-manifest: $SOURCE_ROOT"
        actual_repository=$(manifest_value SYSINT_REPOSITORY "$manifest") ||
            fail "manifest must contain one SYSINT_REPOSITORY"
        actual_commit=$(manifest_value SYSINT_COMMIT "$manifest") ||
            fail "manifest must contain one SYSINT_COMMIT"
    fi

    [[ "$actual_repository" == "$SYSINT_REPOSITORY" ]] ||
        fail "repository mismatch: expected $SYSINT_REPOSITORY, got $actual_repository"
    [[ "$actual_commit" == "$SYSINT_COMMIT" ]] ||
        fail "commit mismatch: expected $SYSINT_COMMIT, got $actual_commit"
}

validate_capstone_mirror() {
    local actual_repository is_bare

    [[ -n "$CAPSTONE_MIRROR" ]] ||
        fail "SYSINT_CAPSTONE_MIRROR is required; refusing network fallback"
    [[ -d "$CAPSTONE_MIRROR" ]] ||
        fail "missing Capstone mirror: $CAPSTONE_MIRROR"
    CAPSTONE_MIRROR_REAL=$(cd "$CAPSTONE_MIRROR" && pwd -P)

    is_bare=$(git --git-dir="$CAPSTONE_MIRROR_REAL" \
        rev-parse --is-bare-repository 2>/dev/null || true)
    if [[ "$is_bare" == true ]]; then
        actual_repository=$(git --git-dir="$CAPSTONE_MIRROR_REAL" \
            remote get-url origin 2>/dev/null) ||
            fail "Capstone mirror has no origin: $CAPSTONE_MIRROR_REAL"
        git --git-dir="$CAPSTONE_MIRROR_REAL" \
            cat-file -e "${CAPSTONE_COMMIT}^{commit}" 2>/dev/null ||
            fail "Capstone mirror lacks pinned commit: $CAPSTONE_COMMIT"
    else
        actual_repository=$(git -c "safe.directory=$CAPSTONE_MIRROR_REAL" \
            -C "$CAPSTONE_MIRROR_REAL" remote get-url origin 2>/dev/null) ||
            fail "Capstone mirror is not a Git repository: $CAPSTONE_MIRROR_REAL"
        git -c "safe.directory=$CAPSTONE_MIRROR_REAL" \
            -C "$CAPSTONE_MIRROR_REAL" \
            cat-file -e "${CAPSTONE_COMMIT}^{commit}" 2>/dev/null ||
            fail "Capstone mirror lacks pinned commit: $CAPSTONE_COMMIT"
    fi

    [[ "$actual_repository" == "$CAPSTONE_REPOSITORY" ]] ||
        fail "Capstone repository mismatch: expected $CAPSTONE_REPOSITORY, got $actual_repository"
}

prepare_source() {
    [[ -d "$SOURCE_ROOT" ]] || fail "missing source: $SOURCE_ROOT"
    [[ "$SOURCE_ROOT" != "$SOURCE_COPY" ]] || fail "source copy must differ from source"
    validate_source

    mkdir -p "$BUILD_ROOT"
    rm -rf -- "$SOURCE_COPY"
    mkdir -p "$SOURCE_COPY"
    if [[ "$SOURCE_KIND" == git ]]; then
        git -c "safe.directory=$SOURCE_REAL" -C "$SOURCE_REAL" \
            archive --format=tar "$SYSINT_COMMIT" | tar -xf - -C "$SOURCE_COPY" ||
            fail "could not export pinned source commit"
    else
        rsync -a --exclude .git "$SOURCE_REAL/" "$SOURCE_COPY/"
    fi

    local patch_file
    for patch_file in "$PATCH_DIR"/*.patch; do
        (
            cd "$SOURCE_COPY"
            GIT_DIR=/dev/null git apply --whitespace=nowarn "$patch_file"
        ) ||
            fail "could not apply patch: $patch_file"
    done

    printf 'source_repository=%s\n' "$SYSINT_REPOSITORY"
    printf 'source_commit=%s\n' "$SYSINT_COMMIT"
    printf 'source_copy=%s\n' "$SOURCE_COPY"
}

select_tool() {
    local preferred=$1
    local fallback=$2
    if command -v "$preferred" >/dev/null 2>&1; then
        command -v "$preferred"
    elif command -v "$fallback" >/dev/null 2>&1; then
        command -v "$fallback"
    else
        fail "missing tool: $preferred or $fallback"
    fi
}

verify_build() {
    local library=$BUILD_DIR/libsyscall_intercept.so.0.1.0
    local file_tool readelf_tool nm_tool sha_tool
    local identity headers dependencies symbols hash compiler_line

    [[ -s "$library" ]] || fail "missing library: $library"
    [[ -L "$BUILD_DIR/libsyscall_intercept.so.0" ]] ||
        fail "missing soname symlink"
    [[ -L "$BUILD_DIR/libsyscall_intercept.so" ]] ||
        fail "missing linker-name symlink"

    file_tool=$(select_tool file file)
    readelf_tool=${RISCV_READELF:-$(select_tool riscv64-linux-gnu-readelf readelf)}
    nm_tool=${RISCV_NM:-$(select_tool riscv64-linux-gnu-nm nm)}
    sha_tool=$(select_tool sha256sum sha256sum)

    identity=$($file_tool "$library")
    headers=$($readelf_tool -h "$library")
    dependencies=$($readelf_tool -d "$library")
    symbols=$($nm_tool -D --defined-only "$library")

    grep -q 'RISC-V' <<<"$identity" || fail "library is not RISC-V"
    grep -q 'RVC' <<<"$identity" || fail "library lacks RVC identity"
    grep -q 'double-float ABI' <<<"$identity" || fail "library is not lp64d"
    grep -Eq 'Machine:[[:space:]]*RISC-V' <<<"$headers" ||
        fail "ELF header is not RISC-V"
    grep -Eq '[[:space:]]intercept_hook_point$' <<<"$symbols" ||
        fail "missing intercept_hook_point"
    grep -Eq '[[:space:]]syscall_no_intercept$' <<<"$symbols" ||
        fail "missing syscall_no_intercept"
    if grep -q 'libcapstone' <<<"$dependencies"; then
        fail "library has a dynamic Capstone dependency"
    fi

    hash=$($sha_tool "$library")
    hash=${hash%%[[:space:]]*}
    compiler_line=$("$RISCV_CC" --version | sed -n '1p')
    mkdir -p "$BUILD_ROOT"
    {
        printf 'source_repository=%s\n' "$SYSINT_REPOSITORY"
        printf 'source_commit=%s\n' "$SYSINT_COMMIT"
        printf 'capstone_repository=%s\n' "$CAPSTONE_REPOSITORY"
        printf 'capstone_commit=%s\n' "$CAPSTONE_COMMIT"
        printf 'compiler=%s\n' "$compiler_line"
        printf 'library=%s\n' "$library"
        printf 'elf_machine=RISC-V\n'
        printf 'elf_identity=%s\n' "$identity"
        printf 'dynamic_capstone=false\n'
        printf 'sha256=%s\n' "$hash"
    } >"$MANIFEST"

    printf '%s\n' "$identity"
    printf 'sha256=%s\n' "$hash"
    printf 'manifest=%s\n' "$MANIFEST"
    printf 'SYSINT_LIB_DIR=%s\n' "$BUILD_DIR"
}

if [[ "$MODE" == verify ]]; then
    if [[ -z "${RISCV_CC:-}" ]]; then
        if [[ "$(uname -m)" == riscv64 ]]; then
            RISCV_CC=$(select_tool cc gcc)
        else
            RISCV_CC=$(select_tool riscv64-linux-gnu-gcc riscv64-linux-gnu-gcc)
        fi
    fi
    verify_build
    printf '%s\n' 'syscall_intercept_verify=PASS'
    exit 0
fi

prepare_source
if [[ "$MODE" == prepare ]]; then
    printf '%s\n' 'syscall_intercept_prepare=PASS'
    exit 0
fi

[[ "$SYSINT_JOBS" =~ ^[1-9][0-9]*$ ]] || fail "invalid SYSINT_JOBS: $SYSINT_JOBS"
if [[ -z "${RISCV_CC:-}" ]]; then
    if [[ "$(uname -m)" == riscv64 ]]; then
        RISCV_CC=$(select_tool cc gcc)
    else
        RISCV_CC=$(select_tool riscv64-linux-gnu-gcc riscv64-linux-gnu-gcc)
    fi
fi
[[ -x "$RISCV_CC" ]] || RISCV_CC=$(command -v "$RISCV_CC") ||
    fail "missing RISC-V compiler: $RISCV_CC"

validate_capstone_mirror
printf 'capstone_repository=%s\n' "$CAPSTONE_REPOSITORY"
printf 'capstone_commit=%s\n' "$CAPSTONE_COMMIT"
printf 'capstone_mirror=%s\n' "$CAPSTONE_MIRROR_REAL"

rm -rf -- "$BUILD_DIR"
mkdir -p "$BUILD_DIR"
env \
    GIT_CONFIG_COUNT=1 \
    GIT_CONFIG_KEY_0="url.file://$CAPSTONE_MIRROR_REAL.insteadOf" \
    GIT_CONFIG_VALUE_0="$CAPSTONE_REPOSITORY" \
    GIT_ALLOW_PROTOCOL=file \
    CMAKE_BUILD_PARALLEL_LEVEL="$SYSINT_JOBS" \
    MAKEFLAGS="-j$SYSINT_JOBS" \
    CC="$RISCV_CC" \
    cmake -S "$SOURCE_COPY" -B "$BUILD_DIR" \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_SYSTEM_NAME=Linux \
    -DCMAKE_SYSTEM_PROCESSOR=riscv64 \
    -DCMAKE_C_COMPILER="$RISCV_CC" \
    -DBUILD_TESTS=OFF \
    -DBUILD_EXAMPLES=OFF \
    -DSTATIC_CAPSTONE=ON \
    -DTREAT_WARNINGS_AS_ERRORS=OFF
env \
    CMAKE_BUILD_PARALLEL_LEVEL="$SYSINT_JOBS" \
    MAKEFLAGS="-j$SYSINT_JOBS" \
    cmake --build "$BUILD_DIR" -j "$SYSINT_JOBS" --target syscall_intercept_shared

verify_build
printf '%s\n' 'syscall_intercept_build=PASS'
