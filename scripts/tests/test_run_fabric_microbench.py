#!/usr/bin/env python3

import importlib.util
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import textwrap
import unittest
from unittest import mock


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
    control_ops = {"scalar-staged": 65, "batched-staged": 17, "blob": 65}[mode]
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
    def test_numa_arguments_are_all_or_none(self) -> None:
        runner = load_runner()
        run_root = "/dev/shm/legofs-fabric-microbench-test"

        without_numa = runner._parse_arguments(["--run-root", run_root])
        self.assertIsNone(runner._numa_placement_from_args(without_numa))

        partial = runner._parse_arguments(
            ["--run-root", run_root, "--staging-numa-node", "4"]
        )
        with self.assertRaisesRegex(runner.RunnerError, "all be provided"):
            runner._numa_placement_from_args(partial)

        complete = runner._parse_arguments(
            [
                "--run-root",
                run_root,
                "--staging-numa-node",
                "4",
                "--server-numa-node",
                "0",
                "--client-numa-node",
                "1",
            ]
        )
        self.assertEqual(
            runner._numa_placement_from_args(complete),
            runner.NumaPlacement(staging_node=4, server_node=0, client_node=1),
        )

    def test_numa_arguments_reject_negative_nodes(self) -> None:
        runner = load_runner()
        args = runner._parse_arguments(
            [
                "--run-root",
                "/dev/shm/legofs-fabric-microbench-test",
                "--staging-numa-node",
                "-1",
                "--server-numa-node",
                "0",
                "--client-numa-node",
                "1",
            ]
        )
        with self.assertRaisesRegex(runner.RunnerError, "non-negative"):
            runner._numa_placement_from_args(args)

    def test_numa_mode_requires_tmpfs_run_root(self) -> None:
        runner = load_runner()
        mountinfo = "\n".join(
            (
                "25 20 8:1 / / rw,relatime - ext4 /dev/sda1 rw",
                "31 25 0:28 / /dev/shm rw,nosuid,nodev - tmpfs tmpfs rw,size=1g",
            )
        )

        self.assertEqual(
            runner._require_tmpfs(
                Path("/dev/shm/legofs-fabric-microbench-test"), mountinfo
            ),
            "tmpfs",
        )
        with self.assertRaisesRegex(runner.RunnerError, "must be on tmpfs"):
            runner._require_tmpfs(Path("/tmp/legofs-fabric-microbench-test"), mountinfo)

    def test_numa_nodes_must_be_online_and_allowed(self) -> None:
        runner = load_runner()
        placement = runner.NumaPlacement(staging_node=4, server_node=0, client_node=1)
        status = "\n".join(
            (
                "Name:\tpython3",
                "Cpus_allowed_list:\t0-7",
                "Mems_allowed_list:\t0-4",
            )
        )
        cpu_lists = {0: "0-1", 1: "2-3", 4: ""}

        runner._validate_numa_nodes(placement, "0-4", status, cpu_lists)

        with self.assertRaisesRegex(runner.RunnerError, "node 4 is not online"):
            runner._validate_numa_nodes(placement, "0-3", status, cpu_lists)

        disallowed_status = status.replace("Mems_allowed_list:\t0-4", "Mems_allowed_list:\t0-3")
        with self.assertRaisesRegex(runner.RunnerError, "node 4 is not allowed"):
            runner._validate_numa_nodes(
                placement, "0-4", disallowed_status, cpu_lists
            )

    def test_server_and_client_nodes_need_allowed_cpus(self) -> None:
        runner = load_runner()
        placement = runner.NumaPlacement(staging_node=4, server_node=0, client_node=1)
        status = "\n".join(
            (
                "Cpus_allowed_list:\t0-1",
                "Mems_allowed_list:\t0-4",
            )
        )
        with self.assertRaisesRegex(runner.RunnerError, "client node 1 has no allowed CPU"):
            runner._validate_numa_nodes(
                placement,
                "0-4",
                status,
                {0: "0-1", 1: "2-3", 4: ""},
            )

    def test_server_and_client_commands_are_numa_pinned(self) -> None:
        runner = load_runner()
        self.assertEqual(
            runner._pinned_command(Path("/opt/bin/legofs-server"), 0, Path("/usr/bin/numactl")),
            [
                "/usr/bin/numactl",
                "--cpunodebind=0",
                "--membind=0",
                "--",
                "/opt/bin/legofs-server",
            ],
        )
        self.assertEqual(
            runner._pinned_command(Path("/opt/bin/legofs-bench"), 1, Path("/usr/bin/numactl")),
            [
                "/usr/bin/numactl",
                "--cpunodebind=1",
                "--membind=1",
                "--",
                "/opt/bin/legofs-bench",
            ],
        )

    def test_numa_maps_parser_reports_resident_bytes_by_node(self) -> None:
        runner = load_runner()
        address = 0x7F1234500000
        numa_maps = "\n".join(
            (
                "00400000 default file=/usr/bin/python mapped=1 N0=1 kernelpagesize_kB=4",
                "7f1234500000 bind:4 file=/dev/shm/staging dirty=2048 active=0 "
                "N4=2048 kernelpagesize_kB=4",
            )
        )

        self.assertEqual(
            runner._numa_snapshot_from_text(numa_maps, address),
            {"resident_bytes": 8 * MIB, "pages_by_node": {"4": 2048}},
        )

    def test_placement_rejects_mixed_node_pages_and_short_residency(self) -> None:
        runner = load_runner()
        mixed = {
            "resident_bytes": 8 * MIB,
            "pages_by_node": {"4": 2047, "0": 1},
        }
        with self.assertRaisesRegex(runner.RunnerError, "before.*outside target node 4"):
            runner._validate_placement_snapshot(mixed, 4, "before")

        short = {
            "resident_bytes": 8 * MIB - 4096,
            "pages_by_node": {"4": 2047},
        }
        with self.assertRaisesRegex(runner.RunnerError, "before.*resident_bytes"):
            runner._validate_placement_snapshot(short, 4, "before")

    def test_placement_rejects_pages_migrated_after_workload(self) -> None:
        runner = load_runner()
        placement = runner.NumaPlacement(staging_node=4, server_node=0, client_node=1)
        before = {
            "resident_bytes": 8 * MIB,
            "pages_by_node": {"4": 2048},
        }
        after = {
            "resident_bytes": 8 * MIB,
            "pages_by_node": {"4": 2047, "0": 1},
        }
        with self.assertRaisesRegex(runner.RunnerError, "after.*outside target node 4"):
            runner._placement_result("tmpfs", placement, before, after)

    def test_placement_result_records_exact_nodes_and_status(self) -> None:
        runner = load_runner()
        placement = runner.NumaPlacement(staging_node=4, server_node=0, client_node=1)
        snapshot = {
            "resident_bytes": 8 * MIB,
            "pages_by_node": {"4": 2048},
        }
        self.assertEqual(
            runner._placement_result("tmpfs", placement, snapshot, snapshot),
            {
                "filesystem": "tmpfs",
                "staging_node": 4,
                "server_node": 0,
                "client_node": 1,
                "before": snapshot,
                "after": snapshot,
                "status": "PASS",
            },
        )

    def test_staging_allocator_uses_target_memory_node(self) -> None:
        runner = load_runner()
        command = runner._staging_touch_command(
            Path("/dev/shm/staging-region.bin"),
            4,
            Path("/usr/bin/numactl"),
        )
        self.assertEqual(
            command[:4],
            ["/usr/bin/numactl", "--membind=4", "--", sys.executable],
        )
        self.assertEqual(
            command[-2:],
            ["/dev/shm/staging-region.bin", str(8 * MIB)],
        )

    def test_placement_failure_removes_owned_run_root(self) -> None:
        runner = load_runner()
        with tempfile.TemporaryDirectory(prefix="fabric-numa-cleanup-") as temp:
            root = Path(temp)
            run_root = root / "legofs-fabric-microbench-run"
            server = root / "legofs-server"
            bench = root / "legofs-bench"
            write_executable(server, "#!/bin/sh\nexit 0\n")
            write_executable(bench, "#!/bin/sh\nexit 0\n")
            runtime = runner.NumaRuntime(
                placement=runner.NumaPlacement(4, 0, 1),
                filesystem="tmpfs",
                numactl=Path("/usr/bin/numactl"),
            )
            validated = (run_root, server, bench, None, runtime)
            output = io.StringIO()
            with (
                mock.patch.object(runner, "_validate_arguments", return_value=validated),
                mock.patch.object(
                    runner,
                    "run_mode",
                    side_effect=runner.RunnerError(
                        "after placement has pages outside target node 4"
                    ),
                ),
                mock.patch("sys.stdout", output),
            ):
                returncode = runner.main(
                    [
                        "--run-root",
                        str(run_root),
                        "--staging-numa-node",
                        "4",
                        "--server-numa-node",
                        "0",
                        "--client-numa-node",
                        "1",
                    ]
                )

            self.assertEqual(returncode, 1)
            self.assertFalse(run_root.exists())
            result = json.loads(output.getvalue())
            self.assertTrue(result["cleanup"]["run_root_removed"])
            self.assertIn("outside target node 4", result["error"])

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

    def test_mode_environment_selects_exactly_one_payload_path(self) -> None:
        runner = load_runner()
        device = Path("/tmp/legofs-fabric-microbench-device")
        scalar = runner.mode_environment("scalar-staged", device, "127.0.0.1:4000")
        batched = runner.mode_environment("batched-staged", device, "127.0.0.1:4000")
        blob = runner.mode_environment("blob", device, "127.0.0.1:4000")

        self.assertEqual(scalar["LEGOFS_FABRIC_STAGED_IO"], "1")
        self.assertEqual(scalar["LEGOFS_FABRIC_BATCHED_IO"], "0")
        self.assertEqual(batched["LEGOFS_FABRIC_STAGED_IO"], "1")
        self.assertEqual(batched["LEGOFS_FABRIC_BATCHED_IO"], "1")
        self.assertEqual(blob["LEGOFS_FABRIC_STAGED_IO"], "0")
        self.assertEqual(blob["LEGOFS_FABRIC_BATCHED_IO"], "0")
        for environment in (scalar, batched, blob):
            self.assertEqual(environment["LEGOFS_BACKEND"], "memory")
            self.assertNotIn("LEGOFS_FABRIC_REGION_ID", environment)
            self.assertEqual(environment["LEGOFS_FABRIC_REGION_SIZE"], str(8 * MIB))
            self.assertEqual(environment["LEGOFS_FABRIC_SLOT_SIZE"], str(MIB))
            self.assertNotIn("LEGOFS_TRUSTED_DIRECT_FINAL", environment)

    def test_validation_rejects_wrong_path_bytes_and_checksum_drift(self) -> None:
        runner = load_runner()
        results = {}
        for mode in runner.MODE_NAMES:
            output = "\n".join(
                (
                    "legofs_bench file_size=16777216 block_size=4194304 iterations=1 "
                    "written_bytes=16777216 read_bytes=16777216 write_secs=0.25 "
                    "read_secs=0.20 write_mib_s=64.0 read_mib_s=80.0 checksum=12345",
                    stats_line("legofs_fabric_client_stats", mode, server=False),
                    stats_line("legofs_fabric_server_stats", mode, server=True),
                )
            )
            results[mode] = runner.parse_mode_output(mode, output)

        comparison = runner.validate_results(results)
        self.assertTrue(comparison["checksums_equal"])
        self.assertEqual(comparison["scalar_control_ops"], 65)
        self.assertEqual(comparison["batched_control_ops"], 17)
        self.assertEqual(comparison["blob_control_ops"], 65)

        results["batched-staged"]["server_stats"]["control_ops"] = 16
        with self.assertRaisesRegex(runner.RunnerError, "control_ops=16, expected 17"):
            runner.validate_results(results)
        results["batched-staged"]["server_stats"]["control_ops"] = 17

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
            run_root = parent / "legofs-fabric-microbench-run"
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
            run_root = root / "legofs-fabric-microbench-run"

            write_executable(
                artifact_dir / "legofs-server",
                r"""
                #!/usr/bin/env python3
                import os
                import signal
                import socket

                address, port = os.environ["LEGOFS_SERVER_ADDR"].rsplit(":", 1)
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
                artifact_dir / "legofs-bench",
                r"""
                #!/usr/bin/env python3
                import os

                mode = os.environ["LEGOFS_FABRIC_MICROBENCH_MODE"]
                with open(os.environ["FAKE_MODE_LOG"], "a", encoding="ascii") as output:
                    output.write(mode + "\n")
                mib = 1024 * 1024
                staged = mode != "blob"
                control = {"scalar-staged": 65, "batched-staged": 17, "blob": 65}[mode]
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
                print("legofs_bench file_size=16777216 block_size=4194304 iterations=1 "
                      "written_bytes=16777216 read_bytes=16777216 write_secs=0.25 "
                      "read_secs=0.20 write_mib_s=64.0 read_mib_s=80.0 checksum=12345")
                print("legofs_fabric_client_stats " + " ".join(f"{k}={v}" for k, v in data.items()))
                data["control_ops"] = control
                data["control_metadata_bytes"] = 4096
                data["owner_teardowns"] = 1 if staged else 0
                print("legofs_fabric_server_stats server=0 " +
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
