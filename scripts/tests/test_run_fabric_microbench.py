#!/usr/bin/env python3

import importlib.util
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import tempfile
import textwrap
import unittest


REPO = Path(__file__).resolve().parents[2]
PYTHON_RUNNER = REPO / "scripts" / "run_fabric_microbench.py"
RUNNER = REPO / "scripts" / "run_fabric_microbench.sh"
MIB = 1024 * 1024


def write_executable(path: Path, body: str) -> None:
    path.write_text(textwrap.dedent(body).lstrip(), encoding="ascii")
    path.chmod(0o755)


def load_runner():
    if not PYTHON_RUNNER.is_file():
        raise AssertionError(f"missing Python runner: {PYTHON_RUNNER}")
    spec = importlib.util.spec_from_file_location("run_fabric_microbench", PYTHON_RUNNER)
    if spec is None or spec.loader is None:
        raise AssertionError(f"cannot load Python runner: {PYTHON_RUNNER}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def stats_line(prefix: str, mode: str, *, server: bool) -> str:
    staged = mode != "blob"
    control_ops = {"scalar-staged": 66, "batched-staged": 18, "blob": 66}[mode]
    values = {
        "control_ops": control_ops if server else 0,
        "control_metadata_bytes": 4096 if server else 0,
        "staged_read_ops": 16 if staged else 0,
        "staged_read_bytes": 16 * MIB if staged else 0,
        "staged_write_ops": 16 if staged else 0,
        "staged_write_bytes": 16 * MIB if staged else 0,
        "trusted_direct_read_ops": 0,
        "trusted_direct_read_bytes": 0,
        "trusted_direct_write_ops": 0,
        "trusted_direct_write_bytes": 0,
        "blob_read_ops": 16 if not staged else 0,
        "blob_read_bytes": 16 * MIB if not staged else 0,
        "blob_write_ops": 16 if not staged else 0,
        "blob_write_bytes": 16 * MIB if not staged else 0,
        "stale_ref_rejections": 0,
        "epoch_rejections": 0,
        "checksum_failures": 0,
        "lease_rejections": 0,
        "quarantine_events": 0,
        "owner_teardowns": 1 if staged and server else 0,
        "active_leases": 0,
        "quarantined_slots": 0,
    }
    server_field = " server=0" if server else ""
    fields = " ".join(f"{key}={value}" for key, value in values.items())
    return f"{prefix}{server_field} {fields}"


class FabricMicrobenchContractTest(unittest.TestCase):
    def test_fixed_modes_and_resource_limits(self) -> None:
        runner = load_runner()
        self.assertEqual(
            runner.MODE_NAMES,
            ("scalar-staged", "batched-staged", "blob"),
        )
        self.assertEqual(runner.FILE_SIZE_BYTES, 16 * MIB)
        self.assertEqual(runner.APPLICATION_CALL_BYTES, 4 * MIB)
        self.assertEqual(runner.STAGING_REGION_BYTES, 8 * MIB)
        self.assertEqual(runner.STAGING_SLOT_BYTES, 1 * MIB)
        self.assertEqual(runner.ITERATIONS, 1)
        self.assertEqual(runner.WORKERS, 1)
        self.assertEqual(runner.MODE_TIMEOUT_SECONDS, 10)
        self.assertRegex(runner.FABRIC_REGION_ID, re.compile(r"^[0-9a-f]{32}$"))

    def test_mode_environment_selects_exactly_one_payload_path(self) -> None:
        runner = load_runner()
        device = Path("/tmp/badfs-fabric-microbench-device")
        scalar = runner.mode_environment("scalar-staged", device, "127.0.0.1:4000")
        batched = runner.mode_environment("batched-staged", device, "127.0.0.1:4000")
        blob = runner.mode_environment("blob", device, "127.0.0.1:4000")

        self.assertEqual(scalar["BADFS_FABRIC_STAGED_IO"], "1")
        self.assertEqual(scalar["BADFS_FABRIC_BATCHED_IO"], "0")
        self.assertEqual(batched["BADFS_FABRIC_STAGED_IO"], "1")
        self.assertEqual(batched["BADFS_FABRIC_BATCHED_IO"], "1")
        self.assertEqual(blob["BADFS_FABRIC_STAGED_IO"], "0")
        self.assertEqual(blob["BADFS_FABRIC_BATCHED_IO"], "0")
        for environment in (scalar, batched, blob):
            self.assertEqual(environment["BADFS_BACKEND"], "memory")
            self.assertEqual(environment["BADFS_FABRIC_REGION_SIZE"], str(8 * MIB))
            self.assertEqual(environment["BADFS_FABRIC_SLOT_SIZE"], str(MIB))
            self.assertEqual(environment["BADFS_TRUSTED_DIRECT_FINAL"], "0")

    def test_validation_rejects_wrong_path_bytes_and_checksum_drift(self) -> None:
        runner = load_runner()
        results = {}
        for mode in runner.MODE_NAMES:
            output = "\n".join(
                (
                    "badfs_bench file_size=16777216 block_size=4194304 iterations=1 "
                    "written_bytes=16777216 read_bytes=16777216 write_secs=0.25 "
                    "read_secs=0.20 write_mib_s=64.0 read_mib_s=80.0 checksum=12345",
                    stats_line("badfs_fabric_client_stats", mode, server=False),
                    stats_line("badfs_fabric_server_stats", mode, server=True),
                )
            )
            results[mode] = runner.parse_mode_output(mode, output)

        comparison = runner.validate_results(results)
        self.assertTrue(comparison["checksums_equal"])
        self.assertEqual(comparison["scalar_control_ops"], 66)
        self.assertEqual(comparison["batched_control_ops"], 18)
        self.assertEqual(comparison["blob_control_ops"], 66)

        results["batched-staged"]["client_stats"]["blob_write_bytes"] = 1
        with self.assertRaisesRegex(runner.RunnerError, "wrong payload path"):
            runner.validate_results(results)
        results["batched-staged"]["client_stats"]["blob_write_bytes"] = 0

        results["blob"]["benchmark"]["checksum"] = 999
        with self.assertRaisesRegex(runner.RunnerError, "checksum"):
            runner.validate_results(results)

    def test_owned_run_root_requires_matching_marker(self) -> None:
        runner = load_runner()
        with tempfile.TemporaryDirectory(prefix="fabric-owner-test-") as temp:
            parent = Path(temp)
            run_root = parent / "badfs-fabric-microbench-run"
            owner = runner.OwnedRunRoot.create(run_root)
            sentinel = run_root / "sentinel"
            sentinel.write_text("owned", encoding="ascii")

            with self.assertRaisesRegex(runner.RunnerError, "ownership marker"):
                runner.remove_owned_run_root(run_root, "wrong-token")
            self.assertTrue(sentinel.is_file())

            runner.remove_owned_run_root(run_root, owner.token)
            self.assertFalse(run_root.exists())

            unknown = parent / "unknown"
            unknown.mkdir()
            (unknown / "keep").write_text("keep", encoding="ascii")
            with self.assertRaisesRegex(runner.RunnerError, "already exists"):
                runner.OwnedRunRoot.create(unknown)
            self.assertTrue((unknown / "keep").is_file())

    def test_cli_runs_three_modes_and_removes_only_its_run_root(self) -> None:
        self.assertTrue(RUNNER.is_file(), f"missing shell runner: {RUNNER}")
        with tempfile.TemporaryDirectory(prefix="fabric-cli-test-") as temp:
            root = Path(temp)
            artifact_dir = root / "artifacts"
            artifact_dir.mkdir()
            mode_log = root / "modes.log"
            result_file = root / "result.json"
            run_root = root / "badfs-fabric-microbench-run"

            write_executable(
                artifact_dir / "badfs-server",
                r"""
                #!/usr/bin/env python3
                import os
                import signal
                import socket

                address, port = os.environ["BADFS_SERVER_ADDR"].rsplit(":", 1)
                listener = socket.socket()
                listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                listener.bind((address, int(port)))
                listener.listen()
                listener.settimeout(0.1)
                running = True

                def stop(_signum, _frame):
                    global running
                    running = False

                signal.signal(signal.SIGTERM, stop)
                while running:
                    try:
                        connection, _ = listener.accept()
                        connection.close()
                    except TimeoutError:
                        pass
                listener.close()
                """,
            )
            write_executable(
                artifact_dir / "badfs-bench",
                r"""
                #!/usr/bin/env python3
                import os

                mode = os.environ["BADFS_FABRIC_MICROBENCH_MODE"]
                with open(os.environ["FAKE_MODE_LOG"], "a", encoding="ascii") as output:
                    output.write(mode + "\n")
                mib = 1024 * 1024
                staged = mode != "blob"
                control = {"scalar-staged": 66, "batched-staged": 18, "blob": 66}[mode]
                common = {
                    "trusted_direct_read_ops": 0,
                    "trusted_direct_read_bytes": 0,
                    "trusted_direct_write_ops": 0,
                    "trusted_direct_write_bytes": 0,
                    "stale_ref_rejections": 0,
                    "epoch_rejections": 0,
                    "checksum_failures": 0,
                    "lease_rejections": 0,
                    "quarantine_events": 0,
                    "active_leases": 0,
                    "quarantined_slots": 0,
                }
                data = {
                    "control_ops": 0,
                    "control_metadata_bytes": 0,
                    "staged_read_ops": 16 if staged else 0,
                    "staged_read_bytes": 16 * mib if staged else 0,
                    "staged_write_ops": 16 if staged else 0,
                    "staged_write_bytes": 16 * mib if staged else 0,
                    "blob_read_ops": 0 if staged else 16,
                    "blob_read_bytes": 0 if staged else 16 * mib,
                    "blob_write_ops": 0 if staged else 16,
                    "blob_write_bytes": 0 if staged else 16 * mib,
                    "owner_teardowns": 0,
                    **common,
                }
                print("badfs_bench file_size=16777216 block_size=4194304 iterations=1 "
                      "written_bytes=16777216 read_bytes=16777216 write_secs=0.25 "
                      "read_secs=0.20 write_mib_s=64.0 read_mib_s=80.0 checksum=12345")
                print("badfs_fabric_client_stats " + " ".join(f"{k}={v}" for k, v in data.items()))
                data["control_ops"] = control
                data["control_metadata_bytes"] = 4096
                data["owner_teardowns"] = 1 if staged else 0
                print("badfs_fabric_server_stats server=0 " +
                      " ".join(f"{k}={v}" for k, v in data.items()))
                """,
            )

            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
                port = probe.getsockname()[1]
            env = os.environ.copy()
            env["FAKE_MODE_LOG"] = str(mode_log)
            completed = subprocess.run(
                [
                    str(RUNNER),
                    "--artifact-dir",
                    str(artifact_dir),
                    "--run-root",
                    str(run_root),
                    "--result-file",
                    str(result_file),
                    "--server-port",
                    str(port),
                ],
                cwd=REPO,
                env=env,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=10,
                check=False,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)
            result = json.loads(result_file.read_text(encoding="ascii"))
            self.assertEqual(result["status"], "PASS")
            self.assertEqual(tuple(result["modes"]), load_runner().MODE_NAMES)
            self.assertEqual(
                mode_log.read_text(encoding="ascii").splitlines(),
                list(load_runner().MODE_NAMES),
            )
            self.assertTrue(result["cleanup"]["run_root_removed"])
            self.assertFalse(run_root.exists())


if __name__ == "__main__":
    unittest.main()
