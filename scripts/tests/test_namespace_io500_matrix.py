import copy
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock


SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location("namespace_matrix", SCRIPTS / "run_namespace_io500_matrix.py")
MATRIX = importlib.util.module_from_spec(spec)
spec.loader.exec_module(MATRIX)


def fixture():
    config = dict(version=1, run_root="/dev/shm/namespace-matrix-unit", timeout=60,
        region_bytes=64 * 1024 ** 3, general_extent_budget=262144, small_segment_budget=4096,
        memory_node="1", cpu_node="0", cq_wait_mode="cooperative_yield",
        authority_wait_mode="cooperative_yield", library_dir="/lib", mpirun="/bin/mpirun",
        io500="/bin/io500", profile="/profile.ini", verifier="/bin/verifier",
        variants={"current": dict(kind="namespace", server="/bin/server", preload="/lib/preload.so",
                                   formatter="/bin/formatter")},
        cases=[dict(name="current-1c-r1", axis="client", variant="current",
                    client_cpus=["1"], server_cpus=["19"], workers=1)])
    paths = [config[key] for key in ("io500", "profile", "verifier")]
    paths += [str(SCRIPTS / name) for name in ("run_namespace_io500_matrix.py",
              "run_namespace_io500_bringup.py", "run_namespace_io500_rank.py")]
    paths += [config["variants"]["current"][key] for key in ("server", "preload", "formatter")]
    config["sha256"] = {path: "0" * 64 for path in paths}
    return config


class MatrixTests(unittest.TestCase):
    def test_rejects_incomparable_placements_and_cpu_overlap(self):
        config = fixture()
        MATRIX.validate(config)
        case = copy.deepcopy(config["cases"][0])
        case.update(name="current-1c-r2", workers=2)
        config["cases"].append(case)
        with self.assertRaisesRegex(ValueError, "workers exceed"):
            MATRIX.validate(config)
        case.update(workers=1, server_cpus=["18"])
        with self.assertRaisesRegex(ValueError, "identical placements"):
            MATRIX.validate(config)
        config["cases"].pop()
        config["cases"][0]["server_cpus"] = ["1"]
        with self.assertRaisesRegex(ValueError, "overlap"):
            MATRIX.validate(config)

    def test_hash_drift_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            artifact = Path(directory) / "binary"
            artifact.write_bytes(b"original")
            config = {"sha256": {str(artifact): MATRIX.digest(artifact)}}
            MATRIX.check_hashes(config)
            artifact.write_bytes(b"replacement")
            with self.assertRaisesRegex(ValueError, "artifact changed"):
                MATRIX.check_hashes(config)

    def test_command_keeps_worker_and_budget_controls(self):
        config = fixture()
        case = config["cases"][0]
        argv = MATRIX.command(config, case, Path("/results"))
        for key, value in [("--server-workers", "1"), ("--server-cpu", "19"),
                           ("--general-extent-budget", "262144"), ("--small-segment-budget", "4096")]:
            self.assertEqual(argv[argv.index(key) + 1], value)
        config["variants"]["reference"] = dict(kind="lifecycle", server="/old/server",
            preload="/old/preload", inspector="/old/inspect", runner="/scripts/legacy",
            placement_verifier="/scripts/placement", rank_launcher="/scripts/rank", port=3345)
        case["variant"] = "reference"
        argv = MATRIX.command(config, case, Path("/results"))
        self.assertEqual(argv[argv.index("--server-runtime-workers") + 1], "1")
        self.assertEqual(argv[argv.index("--config-source") + 1], config["profile"])
        self.assertEqual(argv[argv.index("--io500-bin") + 1], config["io500"])

    def test_failed_case_stops_without_launching_or_overwriting_later_cases(self):
        config = fixture()
        second = dict(config["cases"][0], name="current-1c-r2")
        config["cases"].append(second)
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "matrix"
            config["run_root"] = str(Path(directory) / "unused")
            with mock.patch.object(MATRIX, "validate"), mock.patch.object(MATRIX, "check_hashes"), \
                    mock.patch.object(MATRIX.subprocess, "run", return_value=subprocess.CompletedProcess([], 7)) as launch:
                self.assertEqual(MATRIX.run(config, output), 1)
                self.assertEqual(launch.call_count, 1)
                result = json.loads((output / "matrix.json").read_text())
                self.assertEqual(result["status"], "failed")
                self.assertEqual(len(result["cases"]), 1)
                self.assertFalse((output / second["name"]).exists())
                before = (output / "matrix.json").read_bytes()
                with self.assertRaises(FileExistsError):
                    MATRIX.run(config, output)
                self.assertEqual((output / "matrix.json").read_bytes(), before)

    def test_missing_phase_or_unbalanced_endpoint_cannot_pass(self):
        config = fixture()
        case = config["cases"][0]
        with tempfile.TemporaryDirectory() as directory:
            bundle = Path(directory)
            (bundle / "result.json").write_text(json.dumps(dict(io500_rc=0, all22_completed=True,
                server_children_reaped=True, run_root_removed=True, server_cpus=["19"],
                client_cpus=["1"], server_workers=1)))
            rows = [f"[RESULT] {phase} 1 GiB/s : time 1 seconds" for phase in MATRIX.EXPECTED_PHASES]
            (bundle / "io500.log").write_text("\n".join(rows[:-1]))
            with self.assertRaisesRegex(ValueError, "phase"):
                MATRIX.verify_bundle(config, case, bundle)
            (bundle / "io500.log").write_text("\n".join(rows))
            (bundle / "namespace-serving-1.json").write_text(json.dumps(dict(mpi_rank=0,
                authorities=[dict(authority_id=0, sqe_submitted=3, cqe_consumed=2)])))
            with self.assertRaisesRegex(ValueError, "accounting"):
                MATRIX.verify_bundle(config, case, bundle)

    def test_all22_verifier_version_mismatch_is_rejected(self):
        config = fixture()
        case = config["cases"][0]
        with tempfile.TemporaryDirectory() as directory:
            bundle = Path(directory)
            config["run_root"] = str(bundle / "absent")
            config["profile"] = str(SCRIPTS / "namespace-io500-scaling22.ini")
            (bundle / "io500.ini").write_bytes(Path(config["profile"]).read_bytes())
            (bundle / "result.json").write_text(json.dumps(dict(io500_rc=0, all22_completed=True,
                server_children_reaped=True, run_root_removed=True, server_cpus=["19"],
                client_cpus=["1"], server_workers=1)))
            (bundle / "io500.log").write_text("\n".join(
                f"[RESULT] {phase} 1 GiB/s : time 1 seconds" for phase in MATRIX.EXPECTED_PHASES))
            endpoint = dict(authority_id=0, sqe_submitted=3, cqe_consumed=3,
                bootstrap_tcp_connections=1, bootstrap_tcp_exchanges=1,
                filesystem_tcp_requests_after_cxl_ready=0, legacy_tarpc_calls_after_cxl_ready=0,
                blob_tcp_bytes_after_cxl_ready=0, transport_fallbacks_after_cxl_ready=0,
                unsupported_serving_calls_after_cxl_ready=0)
            (bundle / "namespace-serving-1.json").write_text(json.dumps(dict(mpi_rank=0, authorities=[endpoint])))
            with mock.patch.object(MATRIX.subprocess, "run", return_value=subprocess.CompletedProcess([], 1,
                    "version = a\nresult file ver = b\n[OK] But this is an invalid run!")):
                with self.assertRaisesRegex(ValueError, "verifier"):
                    MATRIX.verify_bundle(config, case, bundle)
            with mock.patch.object(MATRIX.subprocess, "run", return_value=subprocess.CompletedProcess([], 1,
                    "version = a\nresult file ver = a\n[OK] But this is an invalid run!")):
                verified = MATRIX.verify_bundle(config, case, bundle)
                self.assertEqual(len(verified["phases"]), 22)
                (bundle / "namespace-serving-1.json").write_text(json.dumps(dict(mpi_rank=None, authorities=[endpoint])))
                self.assertEqual(len(MATRIX.verify_bundle(config, case, bundle)["phases"]), 22)
                endpoint["namespace_file_reads"] = dict(grants=2, releases=1)
                (bundle / "namespace-serving-1.json").write_text(json.dumps(dict(mpi_rank=None, authorities=[endpoint])))
                with self.assertRaisesRegex(ValueError, "capability"):
                    MATRIX.verify_bundle(config, case, bundle)
                endpoint["namespace_file_reads"]["releases"] = 2
                endpoint["namespace_read_mapping_pool"] = dict(failed=False, live_views=1, acquired_views=3, released_views=2)
                (bundle / "namespace-serving-1.json").write_text(json.dumps(dict(mpi_rank=None, authorities=[endpoint])))
                with self.assertRaisesRegex(ValueError, "mapping pool"):
                    MATRIX.verify_bundle(config, case, bundle)

    def test_analysis_resume_never_retries_failed_workload_or_changes_inputs(self):
        config = fixture()
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            MATRIX.save(output / "config.json", config)
            MATRIX.save(output / "identity.json", {})
            MATRIX.save(output / "matrix.json", dict(status="failed", cases=[dict(
                case=config["cases"][0], runner_rc=1, status="failed")]))
            with self.assertRaisesRegex(ValueError, "never retries"):
                MATRIX.resume_records(config, output)
            record = dict(case=config["cases"][0], runner_rc=0, status="failed", error="analysis error")
            MATRIX.save(output / "matrix.json", dict(status="failed", cases=[record]))
            config["sha256"][str(SCRIPTS / "run_namespace_io500_matrix.py")] = "1" * 64
            with mock.patch.object(MATRIX, "verify_bundle", return_value={}) as verify:
                records = MATRIX.resume_records(config, output)
                self.assertEqual(verify.call_count, 1)
                self.assertEqual(records[0]["status"], "passed")
                self.assertEqual(records[0]["repaired_analysis_error"], "analysis error")
            config["sha256"][config["variants"]["current"]["server"]] = "2" * 64
            with self.assertRaisesRegex(ValueError, "unchanged benchmark inputs"):
                MATRIX.resume_records(config, output)


if __name__ == "__main__":
    unittest.main()
