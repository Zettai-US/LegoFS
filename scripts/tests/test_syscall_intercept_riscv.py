#!/usr/bin/env python3

from pathlib import Path
import re
import unittest


REPO = Path(__file__).resolve().parents[2]
LOCK = REPO / "scripts" / "syscall-intercept-riscv.lock"
PROBE_DIR = REPO / "scripts" / "syscall-intercept-riscv-tests"
PROBE = PROBE_DIR / "abi_probe.c"
PROBE_HOOK = PROBE_DIR / "abi_probe_hook.c"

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


if __name__ == "__main__":
    unittest.main()
