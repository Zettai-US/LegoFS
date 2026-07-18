import importlib.util
from pathlib import Path
import subprocess
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "run_lifecycle_multiclient_checker.py"
SPEC = importlib.util.spec_from_file_location("lifecycle_multiclient_runner", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


class LifecycleMulticlientRunnerTests(unittest.TestCase):
    def result(self, returncode: int, stdout: bytes) -> subprocess.CompletedProcess[bytes]:
        return subprocess.CompletedProcess(
            args=["checker"], returncode=returncode, stdout=stdout, stderr=b""
        )

    def test_positive_requires_real_valid_marker_and_zero_rc(self):
        MODULE.checker_verdict(self.result(0, b"valid?=true\n"), expected_valid=True)
        with self.assertRaises(RuntimeError):
            MODULE.checker_verdict(self.result(1, b"valid?=true\n"), expected_valid=True)
        with self.assertRaises(RuntimeError):
            MODULE.checker_verdict(self.result(0, b"status=ok\n"), expected_valid=True)

    def test_negative_requires_invalid_marker_and_nonzero_rc(self):
        MODULE.checker_verdict(self.result(1, b"valid?=false\n"), expected_valid=False)
        with self.assertRaises(RuntimeError):
            MODULE.checker_verdict(self.result(0, b"valid?=false\n"), expected_valid=False)
        with self.assertRaises(RuntimeError):
            MODULE.checker_verdict(self.result(1, b"checker crashed\n"), expected_valid=False)
        with self.assertRaises(RuntimeError):
            MODULE.checker_verdict(self.result(255, b"valid?=false\n"), expected_valid=False)


if __name__ == "__main__":
    unittest.main()
