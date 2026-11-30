#!/usr/bin/env python3

from pathlib import Path
import json
import os
import subprocess
import tempfile
import unittest


REPO = Path(__file__).resolve().parents[2]
SOURCE = REPO / "scripts" / "microbench" / "legofs_microbench.c"
RUNNER = REPO / "scripts" / "run_legofs_microbench.sh"


class LegoFSMicrobenchTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.build_dir = tempfile.TemporaryDirectory(
            prefix="legofs-microbench-build-"
        )
        cls.binary = Path(cls.build_dir.name) / "legofs_microbench"
        cls.thread_api_binary = (
            Path(cls.build_dir.name) / "legofs_microbench_thread_api"
        )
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
                "-ldl",
            ],
            check=True,
        )
        thread_api_source = Path(cls.build_dir.name) / "thread_api.c"
        thread_api_source.write_text(
            "int legofs_enable_intercept_for_current_thread(void) { return 1; }\n",
            encoding="utf-8",
        )
        subprocess.run(
            [
                "cc",
                "-std=c11",
                "-O2",
                "-pthread",
                "-Wall",
                "-Wextra",
                "-Werror",
                "-rdynamic",
                str(SOURCE),
                str(thread_api_source),
                "-o",
                str(cls.thread_api_binary),
                "-ldl",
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
        return self.run_binary(self.binary, *args)

    def run_binary(
        self, binary: Path, *args: str
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [str(binary), *args],
            check=False,
            capture_output=True,
            text=True,
        )

    def run_json(self, *args: str) -> dict[str, object]:
        result = self.run_bench(*args)
        self.assertEqual(result.returncode, 0, result.stderr)
        lines = result.stdout.splitlines()
        self.assertEqual(len(lines), 1, result.stdout)
        return json.loads(lines[0])

    def run_runner(
        self, *args: str, environment: dict[str, str] | None = None
    ) -> subprocess.CompletedProcess[str]:
        env = os.environ.copy()
        if environment is not None:
            env.update(environment)
        return subprocess.run(
            ["bash", str(RUNNER), *args],
            check=False,
            capture_output=True,
            text=True,
            env=env,
        )

    def assert_success_metrics(
        self, payload: dict[str, object], scenario: str
    ) -> None:
        self.assertEqual(payload["schema"], 1)
        self.assertEqual(payload["scenario"], scenario)
        self.assertEqual(payload["failures"], 0)
        self.assertGreater(payload["operations"], 0)
        self.assertGreater(payload["bytes"], 0)
        self.assertGreater(payload["elapsed_seconds"], 0)
        self.assertLessEqual(payload["latency_p50_us"], payload["latency_p95_us"])
        self.assertLessEqual(payload["latency_p95_us"], payload["latency_p99_us"])

    def assert_success_metadata_metrics(
        self, payload: dict[str, object], scenario: str
    ) -> None:
        self.assertEqual(payload["schema"], 1)
        self.assertEqual(payload["scenario"], scenario)
        self.assertEqual(payload["failures"], 0)
        self.assertGreater(payload["operations"], 0)
        self.assertGreater(payload["elapsed_seconds"], 0)
        self.assertLessEqual(payload["latency_p50_us"], payload["latency_p95_us"])
        self.assertLessEqual(payload["latency_p95_us"], payload["latency_p99_us"])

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

    def test_data_scenarios(self) -> None:
        for scenario, transfer in (
            ("seq-write", 4096),
            ("seq-read", 4096),
            ("rand-write", 47008),
            ("rand-read", 47008),
        ):
            with self.subTest(scenario=scenario):
                payload = self.run_json(
                    "--scenario",
                    scenario,
                    "--root",
                    str(self.root),
                    "--workers",
                    "2",
                    "--bytes-per-worker",
                    "1048576",
                    "--transfer-bytes",
                    str(transfer),
                    "--operations-per-worker",
                    "16",
                    "--seed",
                    "7",
                )
                self.assert_success_metrics(payload, scenario)
                expected_operations = 512 if scenario.startswith("seq-") else 32
                expected_bytes = (
                    2 * 1048576
                    if scenario.startswith("seq-")
                    else 32 * transfer
                )
                self.assertEqual(payload["operations"], expected_operations)
                self.assertEqual(payload["bytes"], expected_bytes)
                self.assertEqual(list(self.root.iterdir()), [])

    def test_random_read_checksum_is_repeatable(self) -> None:
        arguments = (
            "--scenario",
            "rand-read",
            "--root",
            str(self.root),
            "--workers",
            "2",
            "--bytes-per-worker",
            "1048576",
            "--transfer-bytes",
            "47008",
            "--operations-per-worker",
            "16",
            "--seed",
            "19",
        )

        first = self.run_json(*arguments)
        second = self.run_json(*arguments)

        self.assertEqual(first["operations"], second["operations"])
        self.assertEqual(first["checksum"], second["checksum"])
        self.assertNotEqual(first["checksum"], 0)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_private_metadata_scenario(self) -> None:
        payload = self.run_json(
            "--scenario",
            "md-private",
            "--root",
            str(self.root),
            "--workers",
            "2",
            "--files-per-worker",
            "8",
            "--seed",
            "23",
        )

        self.assert_success_metadata_metrics(payload, "md-private")
        self.assertEqual(payload["operations"], 2 * 8 * 4)
        self.assertEqual(payload["bytes"], 0)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_shared_small_file_scenario(self) -> None:
        payload = self.run_json(
            "--scenario",
            "small-shared",
            "--root",
            str(self.root),
            "--workers",
            "2",
            "--files-per-worker",
            "8",
            "--seed",
            "29",
        )

        self.assert_success_metadata_metrics(payload, "small-shared")
        self.assertEqual(payload["operations"], 2 * 8 * 8)
        self.assertEqual(payload["bytes"], 2 * 8 * 3901 * 2)
        self.assertNotEqual(payload["checksum"], 0)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_walk_scenario(self) -> None:
        payload = self.run_json(
            "--scenario",
            "walk",
            "--root",
            str(self.root),
            "--workers",
            "2",
            "--depth",
            "3",
            "--fanout",
            "2",
            "--seed",
            "31",
        )

        self.assert_success_metadata_metrics(payload, "walk")
        self.assertEqual(payload["operations"], 2 * 29)
        self.assertEqual(payload["bytes"], 0)
        self.assertNotEqual(payload["checksum"], 0)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_runner_help_documents_scope_and_limits(self) -> None:
        result = self.run_runner("--help")

        self.assertEqual(result.returncode, 0, result.stderr)
        for value in (
            "seq-write",
            "seq-read",
            "rand-write",
            "rand-read",
            "md-private",
            "small-shared",
            "walk",
            "--suite",
            "CARGO_TARGET_DIR",
            "LEGOFS_MICROBENCH_RUN_ROOT",
            "LEGOFS_MICROBENCH_POOL_DATA_BYTES",
            "128 MiB",
            "32 MiB",
            "8 workers",
            "10 seconds",
            "IO500 is not invoked",
        ):
            self.assertIn(value, result.stdout)

    def test_runner_rejects_caps_before_creating_state(self) -> None:
        cases = (
            (
                ("--scenario", "seq-write", "--workers", "9"),
                {},
                "workers must be between 1 and 8",
            ),
            (
                ("--scenario", "seq-write"),
                {"LEGOFS_MICROBENCH_POOL_DATA_BYTES": str(128 * 1024 * 1024 + 1)},
                "pool data capacity exceeds 134217728 bytes",
            ),
            (
                ("--scenario", "seq-write"),
                {"LEGOFS_MICROBENCH_TIMEOUT_SECONDS": "11"},
                "timeout must be between 1 and 10 seconds",
            ),
        )

        for arguments, environment, message in cases:
            with self.subTest(message=message):
                run_root = self.root / "runner-state"
                result = self.run_runner(
                    *arguments,
                    environment={
                        "CARGO_TARGET_DIR": str(self.root / "missing-target"),
                        "LEGOFS_MICROBENCH_RUN_ROOT": str(run_root),
                        **environment,
                    },
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)
                self.assertFalse(run_root.exists())

    def test_required_worker_interception_api_is_explicit(self) -> None:
        arguments = (
            "--scenario",
            "seq-write",
            "--root",
            str(self.root),
            "--workers",
            "2",
            "--bytes-per-worker",
            "8192",
            "--transfer-bytes",
            "4096",
            "--require-thread-intercept",
        )

        missing = self.run_bench(*arguments)
        present = self.run_binary(self.thread_api_binary, *arguments)

        self.assertNotEqual(missing.returncode, 0)
        self.assertIn("worker interception API is unavailable", missing.stderr)
        self.assertEqual(present.returncode, 0, present.stderr)
        self.assertEqual(json.loads(present.stdout)["failures"], 0)
        self.assertEqual(list(self.root.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
