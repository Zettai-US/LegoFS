#!/usr/bin/env python3

from pathlib import Path
import os
import re
import shutil
import subprocess
import tempfile
import textwrap
import unittest


REPO = Path(__file__).resolve().parents[2]
LOCK = REPO / "scripts" / "syscall-intercept-riscv.lock"
PROBE_DIR = REPO / "scripts" / "syscall-intercept-riscv-tests"
PROBE = PROBE_DIR / "abi_probe.c"
PROBE_HOOK = PROBE_DIR / "abi_probe_hook.c"
BUILD_SCRIPT = REPO / "scripts" / "build-syscall-intercept-riscv.sh"
PRODUCT_BUILD_SCRIPT = BUILD_SCRIPT
COMPATIBILITY_BUILD_SCRIPT = (
    REPO.parents[1] / "scripts" / "build_syscall_intercept_riscv.sh"
)
CHECK_SCRIPT = REPO / "scripts" / "check-syscall-intercept-riscv.sh"
BUILD_LEGOFS = REPO / "scripts" / "build-legofs.sh"
CHECK_ENV = REPO / "scripts" / "check_env.sh"
CHECK_BASIC = REPO / "scripts" / "check_basic.sh"
QEMU_SCRIPT = REPO / "scripts" / "qemu-riscv64-cxl-2node.sh"
BUILD_RS = REPO / "legofs-intercept" / "build.rs"
INTERCEPT_RS = REPO / "legofs-intercept" / "src" / "lib.rs"
VENDORED_SOURCE = REPO / "third_party" / "syscall-intercept-riscv"
INTERCEPT_SOURCE = VENDORED_SOURCE / "src" / "intercept.c"

EXPECTED_REPOSITORY = "https://github.com/alpha-unito/syscall_intercept.git"
EXPECTED_COMMIT = "7dbdf6ab9c576f96843ef2553b7efc7d15cf66b4"
EXPECTED_CAPSTONE_REPOSITORY = "https://github.com/capstone-engine/capstone.git"
EXPECTED_CAPSTONE_COMMIT = "accf4df62f1fba6f92cae692985d27063552601c"


def parse_lock(path: Path) -> dict[str, str]:
    assignments: dict[str, str] = {}
    for line in path.read_text(encoding="ascii").splitlines():
        if not line or line.startswith("#"):
            continue
        match = re.fullmatch(r"([A-Z][A-Z0-9_]*)=([^\s]+)", line)
        if match is None:
            raise AssertionError(f"invalid lock line: {line!r}")
        key, value = match.groups()
        if key in assignments:
            raise AssertionError(f"duplicate lock key: {key}")
        assignments[key] = value
    return assignments


def write_manifest_source(root: Path, repository: str, commit: str) -> None:
    (root / "src" / "arch" / "riscv").mkdir(parents=True)
    (root / ".legofs-source-manifest").write_text(
        f"SYSINT_REPOSITORY={repository}\nSYSINT_COMMIT={commit}\n",
        encoding="ascii",
    )
    (root / "CMakeLists.txt").write_text(
        """
include(CheckLanguage)
execute_process(
        COMMAND ${CMAKE_COMMAND}
        WORKING_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/capstone"
)

execute_process(COMMAND make
        WORKING_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/capstone"
)

set_target_properties(syscall_intercept_shared syscall_intercept_static
	PROPERTIES
	OUTPUT_NAME syscall_intercept)

check_language(CXX)
if(CMAKE_CXX_COMPILER)
	enable_language(CXX)
	add_executable(cpp_test src/cpp_compile_test.cc src/cpp_compile_mock.c)
	add_dependencies(syscall_intercept_base_c cpp_test)
endif()

if(PERFORM_STYLE_CHECKS)
""".lstrip(),
        encoding="ascii",
    )
    (root / "src" / "arch" / "riscv" / "intercept_template.S").write_text(
        """
/*
 */
intercept_asm_wrapper_tmpl:
    addi sp, sp, -72
    addi t6, sp, 72 # sp+72 is the sp value before interception
    sd t6, 0(sp) # original sp on stack
    j intercept_asm_wrapper_patch_desc_addr
post_clone:
    addi sp, sp, -72
    addi t6, sp, 72 # sp+72 is the sp value before interception
    sd t6, 0(sp)
    ld t3, 48(sp)
    ld t4, 56(sp)
    ld t5, 64(sp)
    addi sp, sp, 72

    /*
""".lstrip(),
        encoding="ascii",
    )


def write_executable(path: Path, body: str) -> None:
    path.write_text(textwrap.dedent(body).lstrip(), encoding="ascii")
    path.chmod(0o755)


class SyscallInterceptRiscvContractTest(unittest.TestCase):
    def test_stackless_exit_exact_bytes_and_both_discovery_paths(self) -> None:
        cc = shutil.which("cc")
        if cc is None:
            self.skipTest("host C compiler unavailable")
        with tempfile.TemporaryDirectory(prefix="sysint-stackless-test-") as temp:
            binary = Path(temp) / "stackless-test"
            subprocess.run([
                cc, "-std=c11", "-Wall", "-Wextra", "-Werror",
                "-I" + str(VENDORED_SOURCE / "src"),
                str(PROBE_DIR / "stackless_exit_test.c"), "-o", str(binary),
            ], check=True, capture_output=True, text=True)
            result = subprocess.run([str(binary)], check=True, capture_output=True, text=True)
            self.assertIn("stackless_exit_recognizer=PASS", result.stdout)
        discovery = (VENDORED_SOURCE / "src" / "intercept_desc.c").read_text()
        self.assertIn("keep_stackless_exit_native(desc, patch->syscall_addr)", discovery)
        self.assertIn("keep_stackless_exit_native(desc, code - SYSCALL_INS_SIZE)", discovery)
        self.assertIn("fixed syscall patch manifest site bytes mismatch", discovery)

    def test_fixed_musl_patch_manifest_is_riscv_only(self) -> None:
        descriptor = (VENDORED_SOURCE / "src" / "intercept_desc.c").read_text(
            encoding="ascii"
        )
        runtime = (VENDORED_SOURCE / "src" / "intercept.c").read_text(
            encoding="ascii"
        )
        header = (VENDORED_SOURCE / "src" / "intercept.h").read_text(
            encoding="ascii"
        )
        self.assertIn(
            '#if defined(__riscv)\n#include "legofs_syscall_patch_manifest.h"',
            descriptor,
        )
        self.assertIn(
            "#if defined(__riscv)\n\tconst char *name", runtime
        )
        self.assertIn(
            "#if defined(__riscv)\nvoid load_syscalls_from_fixed_manifest", header
        )

    def test_source_lock_pins_alpha_unito_commit(self) -> None:
        self.assertTrue(LOCK.is_file(), f"missing lock file: {LOCK}")
        self.assertEqual(
            parse_lock(LOCK),
            {
                "SYSINT_REPOSITORY": EXPECTED_REPOSITORY,
                "SYSINT_COMMIT": EXPECTED_COMMIT,
                "CAPSTONE_REPOSITORY": EXPECTED_CAPSTONE_REPOSITORY,
                "CAPSTONE_COMMIT": EXPECTED_CAPSTONE_COMMIT,
            },
        )

    def test_abi_probe_covers_hook_errno_forwarding_and_stack_alignment(self) -> None:
        self.assertTrue(PROBE.is_file(), f"missing probe: {PROBE}")
        self.assertTrue(PROBE_HOOK.is_file(), f"missing probe hook: {PROBE_HOOK}")

        probe = PROBE.read_text(encoding="ascii")
        hook = PROBE_HOOK.read_text(encoding="ascii")

        self.assertIn("#define HANDLED_ITERATIONS 1000", probe)
        self.assertIn('openat(AT_FDCWD, "legofs-sysint-handled"', probe)
        self.assertIn('openat(AT_FDCWD, "legofs-sysint-denied"', probe)
        self.assertIn('open("/dev/null", O_RDONLY)', probe)
        self.assertIn("legofs_probe_calls", probe)
        self.assertIn("legofs_probe_stack_mod16", probe)
        self.assertIn("stack_mod16 == 0", probe)

        self.assertIn("intercept_hook_point = probe_hook", hook)
        self.assertIn("SYS_openat", hook)
        self.assertIn("*result = 424242", hook)
        self.assertIn("*result = -EACCES", hook)
        self.assertIn("stack_pointer & 15U", hook)

    def _obsolete_prepare_copies_source_without_product_patch_stack(self) -> None:
        self.assertTrue(BUILD_SCRIPT.is_file(), f"missing build script: {BUILD_SCRIPT}")
        scratch = REPO / ".worktmp" / "sysint-script-tests"
        scratch.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix="sysint-prepare-test-", dir=scratch
        ) as temp:
            tempdir = Path(temp)
            source = tempdir / "upstream"
            build_root = tempdir / "work"
            write_manifest_source(source, EXPECTED_REPOSITORY, EXPECTED_COMMIT)

            env = os.environ.copy()
            env.update(
                {
                    "SYSINT_ROOT": str(source),
                    "SYSINT_BUILD_ROOT": str(build_root),
                }
            )
            result = subprocess.run(
                ["bash", str(BUILD_SCRIPT), "--prepare-only"],
                cwd=REPO,
                env=env,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                check=False,
            )
            reject_path = (
                build_root
                / "source"
                / "src"
                / "arch"
                / "riscv"
                / "intercept_template.S.rej"
            )
            reject = (
                reject_path.read_text(encoding="ascii") if reject_path.is_file() else ""
            )
            self.assertEqual(result.returncode, 0, f"{result.stdout}\n{reject}")

            original_asm = (
                source / "src" / "arch" / "riscv" / "intercept_template.S"
            ).read_text(encoding="ascii")
            copied_asm = (
                build_root / "source" / "src" / "arch" / "riscv" / "intercept_template.S"
            ).read_text(encoding="ascii")
            original_cmake = (source / "CMakeLists.txt").read_text(encoding="ascii")
            copied_cmake = (build_root / "source" / "CMakeLists.txt").read_text(
                encoding="ascii"
            )

            self.assertEqual(original_asm.count("72"), 7)
            self.assertNotIn("80", original_asm)
            self.assertIn("check_language(CXX)", original_cmake)
            self.assertIn("execute_process(COMMAND make", original_cmake)
            self.assertEqual(copied_asm, original_asm)
            self.assertEqual(copied_cmake, original_cmake)

    def _obsolete_build_mode_verifies_riscv_library_and_writes_manifest(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sysint-build-test-") as temp:
            tempdir = Path(temp)
            source = tempdir / "upstream"
            build_root = tempdir / "work"
            fake_bin = tempdir / "bin"
            fake_bin.mkdir()
            capstone_mirror = tempdir / "capstone.git"
            capstone_mirror.mkdir()
            capstone_mirror_real = capstone_mirror.resolve()
            tool_log = tempdir / "tools.log"
            write_manifest_source(source, EXPECTED_REPOSITORY, EXPECTED_COMMIT)

            real_git = shutil.which("git")
            self.assertIsNotNone(real_git)
            write_executable(
                fake_bin / "git",
                r"""
                #!/bin/sh
                if [ "$1" = "--git-dir=$FAKE_CAPSTONE_MIRROR" ]; then
                    case "$2 $3 $4" in
                        "rev-parse --is-bare-repository ")
                            echo true
                            exit 0
                            ;;
                        "remote get-url origin")
                            echo "$FAKE_CAPSTONE_REPOSITORY"
                            exit 0
                            ;;
                        "cat-file -e "*)
                            [ "$4" = "$FAKE_CAPSTONE_COMMIT^{commit}" ]
                            exit
                            ;;
                    esac
                fi
                exec "$REAL_GIT" "$@"
                """,
            )

            write_executable(
                fake_bin / "cmake",
                r"""
                #!/bin/sh
                printf '%s\n' "$*" >>"$FAKE_TOOL_LOG"
                printf 'git_key=%s git_value=%s protocols=%s parallel=%s makeflags=%s\n' \
                    "$GIT_CONFIG_KEY_0" "$GIT_CONFIG_VALUE_0" \
                    "$GIT_ALLOW_PROTOCOL" "$CMAKE_BUILD_PARALLEL_LEVEL" \
                    "$MAKEFLAGS" >>"$FAKE_TOOL_LOG"
                if [ "$1" = "--build" ]; then
                    build=$2
                    printf 'fake' >"$build/libsyscall_intercept.so.0.1.0"
                    ln -sf libsyscall_intercept.so.0.1.0 "$build/libsyscall_intercept.so.0"
                    ln -sf libsyscall_intercept.so.0 "$build/libsyscall_intercept.so"
                fi
                """,
            )
            write_executable(
                fake_bin / "riscv64-linux-gnu-gcc",
                """
                #!/bin/sh
                echo 'riscv64-linux-gnu-gcc fake 1.0'
                """,
            )
            write_executable(
                fake_bin / "file",
                """
                #!/bin/sh
                echo "$1: ELF 64-bit LSB shared object, UCB RISC-V, RVC, double-float ABI"
                """,
            )
            write_executable(
                fake_bin / "riscv64-linux-gnu-readelf",
                r"""
                #!/bin/sh
                case "$1" in
                    -h) echo '  Machine: RISC-V' ;;
                    -d) echo ' 0x0000000000000001 (NEEDED) Shared library: [libc.so.6]' ;;
                    *) exit 64 ;;
                esac
                """,
            )
            write_executable(
                fake_bin / "riscv64-linux-gnu-nm",
                """
                #!/bin/sh
                echo '0000000000001000 B intercept_hook_point'
                echo '0000000000002000 T syscall_no_intercept'
                """,
            )
            write_executable(
                fake_bin / "sha256sum",
                """
                #!/bin/sh
                echo "deadbeef  $1"
                """,
            )

            env = os.environ.copy()
            env.update(
                {
                    "PATH": f"{fake_bin}:{env['PATH']}",
                    "FAKE_TOOL_LOG": str(tool_log),
                    "FAKE_CAPSTONE_MIRROR": str(capstone_mirror_real),
                    "FAKE_CAPSTONE_REPOSITORY": EXPECTED_CAPSTONE_REPOSITORY,
                    "FAKE_CAPSTONE_COMMIT": EXPECTED_CAPSTONE_COMMIT,
                    "REAL_GIT": str(real_git),
                    "SYSINT_ROOT": str(source),
                    "SYSINT_CAPSTONE_MIRROR": str(capstone_mirror),
                    "SYSINT_BUILD_ROOT": str(build_root),
                    "RISCV_CC": str(fake_bin / "riscv64-linux-gnu-gcc"),
                }
            )
            result = subprocess.run(
                ["bash", str(BUILD_SCRIPT)],
                cwd=REPO,
                env=env,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                check=False,
            )
            self.assertEqual(result.returncode, 0, result.stdout)
            self.assertIn(f"SYSINT_LIB_DIR={build_root / 'build'}", result.stdout)

            calls = tool_log.read_text(encoding="ascii")
            self.assertIn("-DCMAKE_SYSTEM_NAME=Linux", calls)
            self.assertIn("-DCMAKE_SYSTEM_PROCESSOR=riscv64", calls)
            self.assertIn("-DSTATIC_CAPSTONE=ON", calls)
            self.assertIn("-DBUILD_CPP_TEST=OFF", calls)
            self.assertIn(f"--build {build_root / 'build'} -j 2", calls)
            self.assertIn(
                f"git_key=url.file://{capstone_mirror_real}.insteadOf", calls
            )
            self.assertIn(
                f"git_value={EXPECTED_CAPSTONE_REPOSITORY}", calls
            )
            self.assertIn("protocols=file parallel=2 makeflags=-j2", calls)

            manifest = (build_root / "manifest.txt").read_text(encoding="ascii")
            self.assertIn(f"source_repository={EXPECTED_REPOSITORY}", manifest)
            self.assertIn(f"source_commit={EXPECTED_COMMIT}", manifest)
            self.assertIn(
                f"capstone_repository={EXPECTED_CAPSTONE_REPOSITORY}", manifest
            )
            self.assertIn(f"capstone_commit={EXPECTED_CAPSTONE_COMMIT}", manifest)
            self.assertIn("elf_machine=RISC-V", manifest)
            self.assertIn("sha256=deadbeef", manifest)

    def test_workspace_compatibility_builder_delegates_to_legofs(self) -> None:
        script = COMPATIBILITY_BUILD_SCRIPT.read_text(encoding="ascii")
        self.assertIn("components/legofs/scripts/build-syscall-intercept-riscv.sh", script)
        self.assertIn('exec "$LEGOFS_BUILDER" "$@"', script)
        self.assertNotIn("git apply", script)

    def test_product_builder_defaults_to_legofs_vendored_tree(self) -> None:
        script = PRODUCT_BUILD_SCRIPT.read_text(encoding="ascii")
        self.assertIn(
            "${SYSINT_ROOT:-$SCRIPT_DIR/../third_party/syscall-intercept-riscv}",
            script,
        )

    def test_vendored_source_owns_cross_build_changes(self) -> None:
        vendor_manifest = (VENDORED_SOURCE / ".legofs-vendor-source").read_text(
            encoding="ascii"
        )
        cmake = (VENDORED_SOURCE / "CMakeLists.txt").read_text(encoding="ascii")
        asm = (
            VENDORED_SOURCE / "src" / "arch" / "riscv" / "intercept_template.S"
        ).read_text(encoding="ascii")

        self.assertIn(f"upstream_repository={EXPECTED_REPOSITORY}", vendor_manifest)
        self.assertIn(f"upstream_commit={EXPECTED_COMMIT}", vendor_manifest)
        self.assertIn("ownership=LegoFS vendored product source", vendor_manifest)
        self.assertIn("option(BUILD_CPP_TEST", cmake)
        self.assertIn("${CMAKE_COMMAND} --build .", cmake)
        self.assertIn("--parallel $ENV{CMAKE_BUILD_PARALLEL_LEVEL}", cmake)
        self.assertIn("addi sp, sp, -80", asm)
        self.assertNotIn("addi sp, sp, -72", asm)

    def test_vfork_child_bypasses_hooks_until_exec_or_exit(self) -> None:
        source = INTERCEPT_SOURCE.read_text(encoding="ascii")
        self.assertIn("vfork_clone_pending", source)
        self.assertIn("bypass_hook_in_vfork_child", source)
        self.assertIn("CLONE_VM | CLONE_VFORK", source)
        self.assertIn(
            "if (!bypass_hook_in_vfork_child &&\n"
            "\t\t\tintercept_hook_point_clone_child != NULL)",
            source,
        )

        bypass = source.index("if (bypass_hook_in_vfork_child)")
        magic = source.index("if (handle_magic_syscalls", bypass)
        logging = source.index("intercept_log_syscall", bypass)
        hook = source.index("if (intercept_hook_point != NULL)", bypass)
        self.assertLess(bypass, magic)
        self.assertLess(bypass, logging)
        self.assertLess(bypass, hook)

        direct = source[bypass:magic]
        self.assertIn("FIRST_RET_REG = SYSCALL_NR", direct)
        self.assertIn("SECOND_RET_REG = 0", direct)

    def test_product_builder_copies_vendor_and_exports_pinned_capstone(self) -> None:
        script = PRODUCT_BUILD_SCRIPT.read_text(encoding="ascii")
        self.assertIn('cp -a "$SOURCE_REAL"/. "$SOURCE_COPY"/', script)
        self.assertIn('archive --format=tar "$CAPSTONE_COMMIT"', script)
        self.assertIn("generate_syscall_patch_manifest.py", script)
        self.assertIn("-DUSE_PREBUILT_CAPSTONE=ON", script)
        self.assertIn('for variable in RISCV_LD RISCV_OBJCOPY RISCV_OBJDUMP', script)
        self.assertIn('value=$(command -v "$value")', script)

    def test_build_requires_pinned_capstone_mirror_without_network_fallback(self) -> None:
        script = PRODUCT_BUILD_SCRIPT.read_text(encoding="ascii")
        self.assertIn("SYSINT_CAPSTONE_MIRROR", script)
        self.assertIn("refusing network fallback", script)
        self.assertIn('cat-file -e "${CAPSTONE_COMMIT}^{commit}"', script)
        self.assertIn("GIT_ALLOW_PROTOCOL=file", script)
        self.assertIn('CMAKE_BUILD_PARALLEL_LEVEL="$SYSINT_JOBS"', script)
        self.assertIn('MAKEFLAGS="-j$SYSINT_JOBS"', script)
        self.assertIn('LDFLAGS=${LDFLAGS:--fuse-ld=bfd}', script)

    def _obsolete_build_fails_fast_when_capstone_mirror_is_missing(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sysint-mirror-gate-test-") as temp:
            tempdir = Path(temp)
            source = tempdir / "upstream"
            build_root = tempdir / "work"
            write_manifest_source(source, EXPECTED_REPOSITORY, EXPECTED_COMMIT)
            env = os.environ.copy()
            env.pop("SYSINT_CAPSTONE_MIRROR", None)
            env.update(
                {
                    "SYSINT_ROOT": str(source),
                    "SYSINT_BUILD_ROOT": str(build_root),
                    "RISCV_CC": shutil.which("true") or "/usr/bin/true",
                }
            )
            result = subprocess.run(
                ["bash", str(BUILD_SCRIPT)],
                cwd=REPO,
                env=env,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                check=False,
            )
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn("refusing network fallback", result.stdout)
            self.assertFalse((build_root / "build").exists())

    def test_conformance_runner_declares_all_upstream_tests(self) -> None:
        self.assertTrue(CHECK_SCRIPT.is_file(), f"missing check script: {CHECK_SCRIPT}")
        script = CHECK_SCRIPT.read_text(encoding="ascii")
        for test_name in (
            "openat",
            "read",
            "write",
            "statx",
            "fcntl",
            "mkdirat",
            "fork",
            "clone",
        ):
            self.assertRegex(script, rf"(?m)^\s+{test_name}$")
        self.assertIn("abi_probe.c", script)
        self.assertIn("abi_probe_hook.c", script)
        self.assertIn("mkdirat_hook=PASS", script)
        self.assertIn("testdir/testdirfile.txt", script)
        self.assertIn("syscall_intercept_check=PASS", script)

    def test_conformance_runner_help_and_invalid_mode(self) -> None:
        help_result = subprocess.run(
            ["bash", str(CHECK_SCRIPT), "--help"],
            cwd=REPO,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            check=False,
        )
        self.assertEqual(help_result.returncode, 0, help_result.stdout)
        self.assertIn("RISCV_RUNNER", help_result.stdout)

        env = os.environ.copy()
        env["RISCV_RUNNER"] = "invalid"
        invalid_result = subprocess.run(
            ["bash", str(CHECK_SCRIPT)],
            cwd=REPO,
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            check=False,
        )
        self.assertNotEqual(invalid_result.returncode, 0, invalid_result.stdout)
        self.assertIn("must be native or qemu", invalid_result.stdout)

    def test_legofs_scripts_expose_guarded_backend_selection(self) -> None:
        build = BUILD_LEGOFS.read_text(encoding="ascii")
        build_rs = BUILD_RS.read_text(encoding="ascii")
        intercept_rs = INTERCEPT_RS.read_text(encoding="utf-8")
        check_env = CHECK_ENV.read_text(encoding="ascii")
        check_basic = CHECK_BASIC.read_text(encoding="ascii")
        qemu = QEMU_SCRIPT.read_text(encoding="ascii")

        self.assertIn("riscv64) DEFAULT_INTERCEPT_BACKEND=syscall", build)
        self.assertIn(
            "LEGOFS_RISCV_INTERCEPT_BACKEND:-$DEFAULT_INTERCEPT_BACKEND", build
        )
        self.assertIn("--print-intercept-backend", build)
        self.assertIn("legofs-intercept/syscall-intercept-backend", build)
        self.assertIn("build-syscall-intercept-riscv.sh", build)
        self.assertIn("intercept_backend=%s", build)
        self.assertIn("libsyscall_intercept.so.0.1.0", build)
        self.assertIn("SYSINT_BUILD_DIR:-$SYSINT_BUILD_ROOT/build", build)
        self.assertIn("LIBSYSCALL_INTERCEPT_LIB_DIR=$SYSINT_BUILD_DIR", build)
        self.assertIn("dependencies/capstone-5.0.6.git", build)
        self.assertIn('SYSINT_CAPSTONE_MIRROR="$SYSINT_CAPSTONE_MIRROR"', build)
        self.assertIn('SYSINT_JOBS=${SYSINT_JOBS:-$JOBS}', build)
        self.assertIn('LDFLAGS=${LDFLAGS:--fuse-ld=bfd}', build)
        self.assertIn("printf 'ldflags=%s", build)
        self.assertIn("    env \\", build)
        self.assertIn('readelf -d "$INTERCEPT_SO"', build)
        self.assertIn("built preload does not match requested backend", build)

        self.assertIn("CARGO_CFG_TARGET_ARCH", build_rs)
        self.assertIn("CARGO_FEATURE_SYSCALL_INTERCEPT_BACKEND", build_rs)
        self.assertIn("LIBSYSCALL_INTERCEPT_LIB_DIR is required", build_rs)
        self.assertIn("alpha-unito syscall interception backend", intercept_rs)
        self.assertIn("legofs_enable_intercept_for_current_thread", intercept_rs)
        self.assertIn("static THREAD_CLIENT: RefCell<ThreadClient>", intercept_rs)
        self.assertIn("impl Drop for ThreadClient", intercept_rs)
        self.assertIn("write_posix_path_summary(client)", intercept_rs)
        self.assertNotIn("static CLIENT: Lazy<RwLock", intercept_rs)
        for wrapper in ("pread", "pread64", "pwrite", "pwrite64"):
            self.assertIn(f'pub unsafe extern "C" fn {wrapper}(', intercept_rs)

        self.assertIn("libsyscall_intercept.so.0", check_env)
        self.assertIn('$RELEASE_DIR/libsyscall_intercept.so.0"', check_env)
        self.assertIn("intercept_backend=%s", check_env)
        self.assertIn('pgrep -x "$process_name"', check_env)
        self.assertNotIn("pgrep -af", check_env)
        self.assertIn("LD_LIBRARY_PATH", check_basic)
        self.assertIn('$RELEASE_DIR/libsyscall_intercept.so.0"', check_basic)
        self.assertIn('pgrep -x "$process_name"', check_basic)
        self.assertNotIn("pgrep -af", check_basic)
        self.assertIn("directory_check=PASS", check_basic)
        self.assertIn("realpath(directory_path, resolved)", check_basic)
        self.assertIn("opendir(directory_path)", check_basic)
        self.assertIn("fstatat(directory_fd", check_basic)
        self.assertIn('#[cfg(target_arch = "riscv64")]', intercept_rs)
        self.assertIn('$ROOT/third_party/syscall-intercept-riscv', qemu)
        self.assertIn("build-syscall-intercept-riscv.sh", qemu)

    def test_syscall_backend_keeps_riscv_libc_directory_helpers(self) -> None:
        intercept_rs = INTERCEPT_RS.read_text(encoding="utf-8")
        self.assertIn('#[cfg(target_arch = "riscv64")]', intercept_rs)
        for helper in ("opendir", "readdir", "dirfd", "fstatat"):
            self.assertIn(f'pub unsafe extern "C" fn {helper}(', intercept_rs)

    def test_build_legofs_forwards_readonly_sysint_paths_via_env(self) -> None:
        build = BUILD_LEGOFS.read_text(encoding="ascii")
        self.assertIn("    env \\", build)
        for assignment in (
            'SYSINT_ROOT="$SYSINT_ROOT"',
            'SYSINT_CAPSTONE_MIRROR="$SYSINT_CAPSTONE_MIRROR"',
            'SYSINT_BUILD_ROOT="$SYSINT_BUILD_ROOT"',
            'SYSINT_BUILD_DIR="$SYSINT_BUILD_DIR"',
        ):
            self.assertIn(f"    {assignment} \\", build)

    def test_build_legofs_auto_selects_backend_by_native_architecture(self) -> None:
        with tempfile.TemporaryDirectory(prefix="legofs-build-arch-test-") as temp:
            fake_bin = Path(temp) / "bin"
            fake_bin.mkdir()
            fake_uname = fake_bin / "uname"

            def resolve(arch: str, override: str | None = None) -> subprocess.CompletedProcess:
                write_executable(
                    fake_uname,
                    f"""
                    #!/usr/bin/env bash
                    [[ "${{1:-}}" == -m ]] || exit 64
                    printf '%s\\n' {arch!r}
                    """,
                )
                env = os.environ.copy()
                env["PATH"] = f"{fake_bin}{os.pathsep}{env['PATH']}"
                if override is None:
                    env.pop("LEGOFS_RISCV_INTERCEPT_BACKEND", None)
                else:
                    env["LEGOFS_RISCV_INTERCEPT_BACKEND"] = override
                return subprocess.run(
                    ["bash", str(BUILD_LEGOFS), "--print-intercept-backend"],
                    cwd=REPO,
                    env=env,
                    text=True,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    check=False,
                )

            riscv_auto = resolve("riscv64")
            self.assertEqual(riscv_auto.returncode, 0, riscv_auto.stdout)
            self.assertIn("build_arch=riscv64", riscv_auto.stdout)
            self.assertIn(
                "LEGOFS_RISCV_INTERCEPT_BACKEND=syscall", riscv_auto.stdout
            )

            riscv_libc = resolve("riscv64", "libc")
            self.assertEqual(riscv_libc.returncode, 0, riscv_libc.stdout)
            self.assertIn("LEGOFS_RISCV_INTERCEPT_BACKEND=libc", riscv_libc.stdout)

            non_riscv_auto = resolve("x86_64")
            self.assertEqual(non_riscv_auto.returncode, 0, non_riscv_auto.stdout)
            self.assertIn("build_arch=x86_64", non_riscv_auto.stdout)
            self.assertIn(
                "LEGOFS_RISCV_INTERCEPT_BACKEND=libc", non_riscv_auto.stdout
            )

    @unittest.skipUnless(shutil.which("rustc"), "rustc is required")
    def test_riscv_build_script_requires_explicit_linkable_library(self) -> None:
        with tempfile.TemporaryDirectory(prefix="legofs-build-rs-test-") as temp:
            tempdir = Path(temp)
            executable = tempdir / "build-script"
            compile_result = subprocess.run(
                ["rustc", str(BUILD_RS), "-o", str(executable)],
                cwd=REPO,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                check=False,
            )
            self.assertEqual(compile_result.returncode, 0, compile_result.stdout)

            env = os.environ.copy()
            env.pop("LIBSYSCALL_INTERCEPT_LIB_DIR", None)
            env.update(
                {
                    "CARGO_CFG_TARGET_ARCH": "riscv64",
                    "CARGO_FEATURE_SYSCALL_INTERCEPT_BACKEND": "1",
                }
            )
            missing = subprocess.run(
                [str(executable)],
                env=env,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                check=False,
            )
            self.assertNotEqual(missing.returncode, 0, missing.stdout)
            self.assertIn("LIBSYSCALL_INTERCEPT_LIB_DIR is required", missing.stdout)

            library_dir = tempdir / "lib"
            library_dir.mkdir()
            (library_dir / "libsyscall_intercept.so").write_bytes(b"test")
            env["LIBSYSCALL_INTERCEPT_LIB_DIR"] = str(library_dir)
            present = subprocess.run(
                [str(executable)],
                env=env,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                check=False,
            )
            self.assertEqual(present.returncode, 0, present.stdout)
            self.assertIn(f"cargo:rustc-link-search=native={library_dir}", present.stdout)

    def test_build_legofs_rejects_unknown_backend_before_building(self) -> None:
        env = os.environ.copy()
        env["LEGOFS_RISCV_INTERCEPT_BACKEND"] = "unknown"
        result = subprocess.run(
            ["bash", str(BUILD_LEGOFS)],
            cwd=REPO,
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            check=False,
        )
        self.assertEqual(result.returncode, 64, result.stdout)
        self.assertIn("invalid LEGOFS_RISCV_INTERCEPT_BACKEND", result.stdout)


if __name__ == "__main__":
    unittest.main()
