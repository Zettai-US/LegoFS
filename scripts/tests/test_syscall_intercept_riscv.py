#!/usr/bin/env python3

from pathlib import Path
import os
import re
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
CHECK_SCRIPT = REPO / "scripts" / "check-syscall-intercept-riscv.sh"

EXPECTED_REPOSITORY = "https://github.com/alpha-unito/syscall_intercept.git"
EXPECTED_COMMIT = "7dbdf6ab9c576f96843ef2553b7efc7d15cf66b4"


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
    (root / ".badfs-source-manifest").write_text(
        f"SYSINT_REPOSITORY={repository}\nSYSINT_COMMIT={commit}\n",
        encoding="ascii",
    )
    (root / "CMakeLists.txt").write_text(
        """
include(CheckLanguage)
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
    def test_source_lock_pins_alpha_unito_commit(self) -> None:
        self.assertTrue(LOCK.is_file(), f"missing lock file: {LOCK}")
        self.assertEqual(
            parse_lock(LOCK),
            {
                "SYSINT_REPOSITORY": EXPECTED_REPOSITORY,
                "SYSINT_COMMIT": EXPECTED_COMMIT,
            },
        )

    def test_abi_probe_covers_hook_errno_forwarding_and_stack_alignment(self) -> None:
        self.assertTrue(PROBE.is_file(), f"missing probe: {PROBE}")
        self.assertTrue(PROBE_HOOK.is_file(), f"missing probe hook: {PROBE_HOOK}")

        probe = PROBE.read_text(encoding="ascii")
        hook = PROBE_HOOK.read_text(encoding="ascii")

        self.assertIn("#define HANDLED_ITERATIONS 1000", probe)
        self.assertIn('openat(AT_FDCWD, "badfs-sysint-handled"', probe)
        self.assertIn('openat(AT_FDCWD, "badfs-sysint-denied"', probe)
        self.assertIn('open("/dev/null", O_RDONLY)', probe)
        self.assertIn("badfs_probe_calls", probe)
        self.assertIn("badfs_probe_stack_mod16", probe)
        self.assertIn("stack_mod16 == 0", probe)

        self.assertIn("intercept_hook_point = probe_hook", hook)
        self.assertIn("SYS_openat", hook)
        self.assertIn("*result = 424242", hook)
        self.assertIn("*result = -EACCES", hook)
        self.assertIn("stack_pointer & 15U", hook)

    def test_prepare_patches_owned_copy_and_preserves_manifest_source(self) -> None:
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
            patched_asm = (
                build_root / "source" / "src" / "arch" / "riscv" / "intercept_template.S"
            ).read_text(encoding="ascii")
            original_cmake = (source / "CMakeLists.txt").read_text(encoding="ascii")
            patched_cmake = (build_root / "source" / "CMakeLists.txt").read_text(
                encoding="ascii"
            )

            self.assertEqual(original_asm.count("72"), 7)
            self.assertNotIn("80", original_asm)
            self.assertIn("check_language(CXX)", original_cmake)
            self.assertEqual(patched_asm.count("80"), 7)
            self.assertNotIn("72", patched_asm)
            self.assertNotIn("check_language(CXX)", patched_cmake)

    def test_build_mode_verifies_riscv_library_and_writes_manifest(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sysint-build-test-") as temp:
            tempdir = Path(temp)
            source = tempdir / "upstream"
            build_root = tempdir / "work"
            fake_bin = tempdir / "bin"
            fake_bin.mkdir()
            tool_log = tempdir / "tools.log"
            write_manifest_source(source, EXPECTED_REPOSITORY, EXPECTED_COMMIT)

            write_executable(
                fake_bin / "cmake",
                r"""
                #!/bin/sh
                printf '%s\n' "$*" >>"$FAKE_TOOL_LOG"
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
                    "SYSINT_ROOT": str(source),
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
            self.assertIn(f"--build {build_root / 'build'} -j 2", calls)

            manifest = (build_root / "manifest.txt").read_text(encoding="ascii")
            self.assertIn(f"source_repository={EXPECTED_REPOSITORY}", manifest)
            self.assertIn(f"source_commit={EXPECTED_COMMIT}", manifest)
            self.assertIn("elf_machine=RISC-V", manifest)
            self.assertIn("sha256=deadbeef", manifest)

    def test_default_source_is_ref_repo_sibling(self) -> None:
        script = BUILD_SCRIPT.read_text(encoding="ascii")
        self.assertIn(
            "${SYSINT_ROOT:-$SCRIPT_DIR/../../syscall_intercept-riscv}", script
        )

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


if __name__ == "__main__":
    unittest.main()
