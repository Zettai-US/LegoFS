import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock


SCRIPT = Path(__file__).resolve().parents[1] / "giga_native_rank.py"
SPEC = importlib.util.spec_from_file_location("giga_native_rank", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
sys.modules[SPEC.name] = MODULE


class GigaNativeRankTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        SPEC.loader.exec_module(MODULE)

    def test_openmpi_rank_selects_cpu_and_endpoint(self):
        rank = MODULE.resolve_rank({"OMPI_COMM_WORLD_RANK": "1"})
        with mock.patch.dict(MODULE.os.environ, {"BASE": "kept"}, clear=True):
            command, environment = MODULE.build_rank_exec(
                rank,
                (1, 7),
                1,
                0,
                "/usr/bin/numactl",
                ["/opt/io500", "config.ini"],
            )
        self.assertEqual(
            command,
            [
                "/usr/bin/numactl",
                "--physcpubind=7",
                "--membind=1",
                "--",
                "/opt/io500",
                "config.ini",
            ],
        )
        self.assertEqual(environment["LEGOFS_CLIENT_ENDPOINT_ID"], "1")
        self.assertEqual(environment["BASE"], "kept")

    def test_mpich_and_pmix_rank_are_supported(self):
        self.assertEqual(MODULE.resolve_rank({"PMI_RANK": "2"}), 2)
        self.assertEqual(MODULE.resolve_rank({"PMIX_RANK": "3"}), 3)
        self.assertEqual(
            MODULE.resolve_rank({"PMI_RANK": "4", "PMIX_RANK": "4"}),
            4,
        )

    def test_missing_invalid_or_conflicting_rank_is_rejected(self):
        cases = (
            {},
            {"OMPI_COMM_WORLD_RANK": ""},
            {"OMPI_COMM_WORLD_RANK": "-1"},
            {"OMPI_COMM_WORLD_RANK": "not-a-number"},
            {"PMI_RANK": "0", "OMPI_COMM_WORLD_RANK": "1"},
        )
        for environment in cases:
            with self.subTest(environment=environment):
                with self.assertRaises(MODULE.RankLaunchError):
                    MODULE.resolve_rank(environment)

    def test_cpu_map_is_decimal_unique_and_nonnegative(self):
        self.assertEqual(MODULE.parse_cpu_map("1,7,13"), (1, 7, 13))
        for value in ("", "1,", "1, 1", "1,1", "-1,7", "0x1,7", "one"):
            with self.subTest(value=value):
                with self.assertRaises(MODULE.RankLaunchError):
                    MODULE.parse_cpu_map(value)

    def test_build_rejects_out_of_range_rank_and_invalid_arguments(self):
        cases = (
            (2, (1, 7), 1, 0, ["true"]),
            (-1, (1, 7), 1, 0, ["true"]),
            (0, (1,), -1, 0, ["true"]),
            (0, (1,), 1, -1, ["true"]),
            (0, (1,), 1, 0, []),
        )
        for rank, cpus, node, endpoint, command in cases:
            with self.subTest(
                rank=rank, cpus=cpus, node=node, endpoint=endpoint, command=command
            ):
                with self.assertRaises(MODULE.RankLaunchError):
                    MODULE.build_rank_exec(
                        rank, cpus, node, endpoint, "/usr/bin/numactl", command
                    )

    def test_main_executes_numactl_command(self):
        argv = [
            "--client-cpus",
            "1,7",
            "--memory-node",
            "1",
            "--endpoint-base",
            "5",
            "--numactl",
            "/usr/bin/numactl",
            "--",
            "/opt/io500",
            "config.ini",
        ]
        with mock.patch.dict(
            MODULE.os.environ, {"OMPI_COMM_WORLD_RANK": "1"}, clear=True
        ), mock.patch.object(MODULE.os, "execvpe") as execvpe:
            self.assertEqual(MODULE.main(argv), 0)
        command, arguments, environment = execvpe.call_args.args
        self.assertEqual(command, "/usr/bin/numactl")
        self.assertEqual(command, arguments[0])
        self.assertEqual(arguments[-2:], ["/opt/io500", "config.ini"])
        self.assertEqual(environment["LEGOFS_CLIENT_ENDPOINT_ID"], "6")

    def test_placement_mode_runs_inside_numactl_and_records_interval(self):
        with tempfile.TemporaryDirectory() as temporary:
            argv = [
                "--client-cpus",
                "1,7",
                "--memory-node",
                "1",
                "--placement-dir",
                temporary,
                "--",
                "/opt/io500",
                "config.ini",
            ]
            with mock.patch.dict(
                MODULE.os.environ, {"OMPI_COMM_WORLD_RANK": "1"}, clear=True
            ), mock.patch.object(MODULE.os, "execvpe") as execvpe:
                self.assertEqual(MODULE.main(argv), 0)
            arguments = execvpe.call_args.args[1]
            separator = arguments.index("--")
            self.assertEqual(arguments[separator + 1], sys.executable)
            self.assertIn("--record-bound-placement", arguments)
            self.assertEqual(arguments[-2:], ["/opt/io500", "config.ini"])

            completed = mock.Mock(returncode=0)
            bound_argv = arguments[separator + 3 :]
            with mock.patch.dict(
                MODULE.os.environ,
                {"OMPI_COMM_WORLD_RANK": "1", "LEGOFS_CLIENT_ENDPOINT_ID": "1"},
                clear=True,
            ), mock.patch.object(
                MODULE, "current_allowed_cpus", return_value={7}
            ), mock.patch.object(MODULE, "cpu_llc_id", return_value=1), mock.patch.object(
                MODULE.time, "monotonic_ns", side_effect=(10, 30)
            ), mock.patch.object(
                MODULE.subprocess, "run", return_value=completed
            ) as execute:
                self.assertEqual(MODULE.record_bound_main(bound_argv), 0)
            record = json.loads((Path(temporary) / "rank-1.json").read_text())
            self.assertEqual(record["allowed_cpus"], [7])
            self.assertEqual(record["llc_id"], 1)
            self.assertEqual(record["begin_ns"], 10)
            self.assertEqual(record["end_ns"], 30)
            self.assertEqual(record["rc"], 0)
            self.assertEqual(execute.call_args.args[0], ["/opt/io500", "config.ini"])


if __name__ == "__main__":
    unittest.main()
