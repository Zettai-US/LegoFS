#!/usr/bin/env python3

from pathlib import Path
import subprocess
import tempfile
import unittest


REPO = Path(__file__).resolve().parents[2]
SOURCE = REPO / "scripts" / "microbench" / "legofs_microbench.c"


class LegoFSMicrobenchTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.build_dir = tempfile.TemporaryDirectory(
            prefix="legofs-microbench-build-"
        )
        cls.binary = Path(cls.build_dir.name) / "legofs_microbench"
        subprocess.run(
            [
                "cc",
                "-std=c11",
                "-O2",
                "-pthread",
                "-Wall",
                "-Wextra",
                "-Werror",
                str(SOURCE),
                "-o",
                str(cls.binary),
            ],
            check=True,
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.build_dir.cleanup()

    def setUp(self) -> None:
        self.root_dir = tempfile.TemporaryDirectory(
            prefix="legofs-microbench-root-"
        )
        self.root = Path(self.root_dir.name)

    def tearDown(self) -> None:
        self.root_dir.cleanup()

    def run_bench(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [str(self.binary), *args],
            check=False,
            capture_output=True,
            text=True,
        )

    def test_help_lists_all_scenarios(self) -> None:
        result = self.run_bench("--help")

        self.assertEqual(result.returncode, 0, result.stderr)
        for name in (
            "seq-write",
            "seq-read",
            "rand-write",
            "rand-read",
            "md-private",
            "small-shared",
            "walk",
        ):
            self.assertIn(name, result.stdout)

    def test_rejects_workers_above_hard_cap(self) -> None:
        result = self.run_bench(
            "--scenario",
            "seq-write",
            "--root",
            str(self.root),
            "--workers",
            "9",
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("workers must be between 1 and 8", result.stderr)

    def test_rejects_more_than_32_mib_live_data(self) -> None:
        result = self.run_bench(
            "--scenario",
            "seq-write",
            "--root",
            str(self.root),
            "--workers",
            "8",
            "--bytes-per-worker",
            str(5 * 1024 * 1024),
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            "aggregate live data exceeds 33554432 bytes",
            result.stderr,
        )


if __name__ == "__main__":
    unittest.main()
