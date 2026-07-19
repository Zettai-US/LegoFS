import importlib.util
import json
from pathlib import Path
import struct
import sys
import tempfile
import unittest
from unittest import mock


SCRIPT = Path(__file__).resolve().parents[1] / "run_lifecycle_io500.py"
SPEC = importlib.util.spec_from_file_location("run_lifecycle_io500", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
sys.modules[SPEC.name] = MODULE
SPEC.loader.exec_module(MODULE)


def inspection_record(*, fresh=True):
    fabric = {
        key: 0
        for key in (
            *MODULE.LEGACY_COUNTERS,
            "staged_read_ops",
            "staged_write_ops",
            "trusted_direct_read_ops",
            "trusted_direct_write_ops",
            "trusted_direct_write_bytes",
            "blob_read_ops",
            "blob_read_bytes",
            "blob_write_ops",
        )
    }
    audit = {
        "published_ranges": 0,
        "pending_operations": 0,
        "quarantined_extents": 0,
        "reusable_extents": 0,
        "backend_live_extents": 0,
        "extent_states": {},
    }
    if not fresh:
        fabric.update(
            {
                "trusted_direct_write_ops": 4,
                "trusted_direct_write_bytes": 8192,
                "blob_read_ops": 3,
                "blob_read_bytes": 4096,
            }
        )
        audit.update(
            {
                "published_ranges": 1,
                "backend_live_extents": 2,
                "extent_states": {"11": "published", "12": "retired"},
            }
        )
    return {
        "schema_version": "badfs.lifecycle.inspection.v1",
        "server": 0,
        "fabric": fabric,
        "audit": audit,
    }


def trace_event(sequence, name, *, operation=1, result="pending"):
    return {
        "schema_version": "badfs.lifecycle.v1",
        "run_id": "semantic-run",
        "seq": sequence,
        "event": name,
        "op_id": operation,
        "result": result,
        "error": "",
        "fault_point": "",
        "fault_seed": 0,
        "fault_trigger_limit": 0,
        "fenced": name == "store_direct",
        "published": name == "publish",
    }


def valid_trace():
    names = (
        "reserve",
        "prepare",
        "grant_direct",
        "store_direct",
        "persist",
        "commit",
        "publish",
        "read",
    )
    events = []
    for sequence, name in enumerate(names, 1):
        operation = 0 if name == "read" else 1
        result = "success" if name in ("publish", "read") else "pending"
        events.append(trace_event(sequence, name, operation=operation, result=result))
    return events


def write_trace(path, events):
    path.write_text(
        "".join(json.dumps(event, sort_keys=True) + "\n" for event in events),
        encoding="utf-8",
    )


def posix_stats(value=1):
    return {
        "open_ops": value,
        "read_ops": value,
        "read_bytes": value,
        "write_ops": value,
        "write_bytes": value,
        "sync_ops": value,
        "close_ops": value,
        "rename_ops": 0,
        "truncate_ops": 0,
        "unlink_ops": value,
    }


class LifecycleIo500RunnerTests(unittest.TestCase):
    def test_config_has_frozen_hash_tasks_and_geometry(self):
        record = MODULE.validate_config_source(MODULE.CONFIG_SOURCE)
        self.assertEqual(record["sha256"], MODULE.CONFIG_SOURCE_SHA256)
        self.assertEqual(record["tasks"], list(MODULE.EXPECTED_TASKS))
        self.assertEqual(MODULE.LIFECYCLE_MAX_EXTENTS, 2048)
        self.assertEqual(MODULE.POOL_DATA_BYTES, 2 * 1024 * 1024 * 1024)

    @unittest.skipUnless(MODULE.shutil.which("strings"), "strings is required")
    def test_binary_version_gate_requires_matching_io500_identity(self):
        with tempfile.TemporaryDirectory() as temporary:
            strings = Path(MODULE.shutil.which("strings"))
            binary = Path(temporary) / "binary"
            binary.write_bytes(b"prefix\0io500-isc26_v2\0suffix")
            record = MODULE.require_embedded_version(strings, binary)
            self.assertEqual(record["required"], MODULE.IO500_VERSION)
            self.assertEqual(record["accepted"], [MODULE.IO500_VERSION])
            binary.write_bytes(b"prefix\0io500-isc26_v2-117\0suffix")
            record = MODULE.require_embedded_version(strings, binary)
            self.assertEqual(record["accepted"], ["io500-isc26_v2-117"])
            MODULE.require_matching_io500_identities(record, record)
            with self.assertRaises(MODULE.RunnerError):
                MODULE.require_matching_io500_identities(
                    record,
                    {**record, "accepted": [MODULE.IO500_VERSION]},
                )
            binary.write_bytes(b"prefix\0io500-isc26_v2-local\0suffix")
            with self.assertRaises(MODULE.RunnerError):
                MODULE.require_embedded_version(strings, binary)
            binary.write_bytes(b"prefix\0io500-older\0suffix")
            with self.assertRaises(MODULE.RunnerError):
                MODULE.require_embedded_version(strings, binary)

    def test_cxl_host_gate_requires_node_four_and_node_zero_control(self):
        args = MODULE.argparse.Namespace(
            claim="cxl-numa-samehost", cpu_node=0, memory_node=4, wrong_node=0
        )
        snapshot = {
            "architecture": "x86_64",
            "run_disk": {"free": MODULE.POOL_BYTES + 512 * MODULE.MIB},
            "allowed_root_disk": {"free": 512 * MODULE.MIB},
            "run_filesystem": {"filesystem": "tmpfs"},
            "cxl_mem0_ram_size": "0x8000000000",
            "cxl_mem0_pmem_size": "0x0",
            "online_nodes": "0-4",
            "allowed_memories": [0, 1, 2, 3, 4],
            "allowed_cpus": [0, 1, 2, 3],
        }

        def node_inventory(path):
            if "node0" in str(path):
                return "0-3"
            if "node4" in str(path):
                return ""
            return None

        with mock.patch.object(MODULE, "read_optional", side_effect=node_inventory):
            MODULE.validate_host(args, snapshot)
            args.memory_node = 3
            with self.assertRaises(MODULE.RunnerError):
                MODULE.validate_host(args, snapshot)

    def test_mount_record_only_parses_findmnt_output(self):
        completed = {
            "rc": 0,
            "stdout": "tmpfs /dev/shm tmpfs rw,nosuid,nodev\n",
            "stderr": "",
        }
        with mock.patch.object(MODULE, "required_command", return_value=completed):
            record = MODULE.mount_record(Path("/dev/shm"))
        self.assertEqual(record["filesystem"], "tmpfs")
        self.assertEqual(record["target"], "/dev/shm")
        self.assertEqual(record["source"], "tmpfs")

    def test_trace_accepts_direct_causal_chain(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "trace.jsonl"
            events = valid_trace()
            events[3]["fault_point"] = "trusted_unmap"
            conflict = trace_event(0, "reserve_rejected", operation=2, result="conflict")
            conflict["error"] = "range_conflict"
            unlinked = trace_event(0, "unlink_retire", result="stale")
            unlinked["fault_point"] = "unlink"
            unlinked["error"] = "file_unlinked"
            events.extend((conflict, unlinked))
            for sequence, event in enumerate(events, 1):
                event["seq"] = sequence
            write_trace(path, events)
            summary = MODULE.parse_trace(path, "semantic-run")
            self.assertEqual(summary["published_operations"], 1)
            self.assertEqual(summary["event_counts"]["store_direct"], 1)
            self.assertEqual(summary["controlled_outcomes"]["conflict:range_conflict"], 1)
            self.assertEqual(summary["controlled_outcomes"]["stale:file_unlinked"], 1)

    def test_trace_rejects_reordered_publish_fault_and_missing_read(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "trace.jsonl"
            reordered = valid_trace()
            reordered[4], reordered[6] = reordered[6], reordered[4]
            for sequence, event in enumerate(reordered, 1):
                event["seq"] = sequence
            write_trace(path, reordered)
            with self.assertRaises(MODULE.RunnerError):
                MODULE.parse_trace(path, "semantic-run")

            faulted = valid_trace()
            faulted[1]["fault_point"] = "after_prepare"
            faulted[1]["fault_seed"] = 7
            faulted[1]["fault_trigger_limit"] = 1
            write_trace(path, faulted)
            with self.assertRaisesRegex(MODULE.RunnerError, "fault injection"):
                MODULE.parse_trace(path, "semantic-run")

            triggered = valid_trace()
            triggered[1]["event"] = "fault_trigger"
            triggered[1]["error"] = "injected_eio"
            write_trace(path, triggered)
            with self.assertRaisesRegex(MODULE.RunnerError, "fault injection"):
                MODULE.parse_trace(path, "semantic-run")

            unexpected_conflict = valid_trace()
            unexpected_conflict[1]["result"] = "conflict"
            unexpected_conflict[1]["error"] = "range_conflict"
            write_trace(path, unexpected_conflict)
            with self.assertRaisesRegex(MODULE.RunnerError, "controlled outcome"):
                MODULE.parse_trace(path, "semantic-run")

            write_trace(path, valid_trace()[:-1])
            with self.assertRaises(MODULE.RunnerError):
                MODULE.parse_trace(path, "semantic-run")

    def test_inspection_accepts_fresh_and_quiescent_final_state(self):
        MODULE.validate_fresh_inspection(inspection_record())
        accepted = MODULE.validate_final_inspection(inspection_record(fresh=False))
        self.assertEqual(accepted["audit"]["backend_live_extents"], 2)

    def test_inspection_rejects_legacy_data_activity(self):
        record = inspection_record(fresh=False)
        record["fabric"]["legacy_write_file_block_ops"] = 1
        with self.assertRaises(MODULE.RunnerError):
            MODULE.validate_final_inspection(record)

    def test_posix_summary_aggregates_rank_activity(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            for rank in range(2):
                for process in range(2):
                    record = {
                        "schema_version": "badfs.posix.path-summary.v1",
                        "pid": 100 + rank * 2 + process,
                        "owner": 200 + rank * 2 + process,
                        "mpi_rank": rank,
                        "stats": posix_stats(1 if process == 0 else 0),
                    }
                    (directory / f"posix-path-{rank}-{process}.json").write_text(
                        json.dumps(record), encoding="utf-8"
                    )
            summary = MODULE.parse_posix_summaries(directory)
            self.assertEqual(summary["file_count"], 4)
            self.assertEqual(summary["active_file_count"], 2)
            self.assertEqual(summary["mpi_ranks"], [0, 1])
            self.assertEqual(summary["aggregate"]["write_ops"], 2)
            self.assertEqual(summary["rank_aggregates"][0]["stats"]["write_ops"], 1)
            self.assertEqual(summary["rank_aggregates"][1]["stats"]["write_ops"], 1)

            second = directory / "posix-path-1-0.json"
            record = json.loads(second.read_text(encoding="utf-8"))
            record["mpi_rank"] = 0
            second.write_text(json.dumps(record), encoding="utf-8")
            with self.assertRaises(MODULE.RunnerError):
                MODULE.parse_posix_summaries(directory)
            record["mpi_rank"] = 1
            second.write_text(json.dumps(record), encoding="utf-8")

            for path in directory.glob("*.json"):
                record = json.loads(path.read_text(encoding="utf-8"))
                record["stats"]["write_ops"] = 0
                record["stats"]["write_bytes"] = 0
                path.write_text(json.dumps(record), encoding="utf-8")
            with self.assertRaises(MODULE.RunnerError):
                MODULE.parse_posix_summaries(directory)

    def test_bounded_workload_summary_requires_path_and_validity_axes(self):
        with tempfile.TemporaryDirectory() as temporary:
            result_path = Path(temporary) / "result.txt"
            sections = "\n".join(f"[{name}]\nscore = 1" for name in MODULE.EXPECTED_TASKS)
            result_path.write_text(
                f"[run]\nprocs = 2\n{sections}\n[SCORE]\nSCORE = 1.0 [INVALID]\n",
                encoding="utf-8",
            )
            result = MODULE.parse_io500_result(result_path)
            verifier = {
                "rc": 1,
                "stdout": "[OK] But this is an invalid run!\n",
                "stderr": "",
            }
            axes = MODULE.validate_workload_axes(0, result, verifier)
            self.assertTrue(axes["program_path"])
            self.assertFalse(axes["no_invalid"])
            self.assertFalse(axes["verify_clean"])
            self.assertTrue(axes["verify_hash_ok"])
            self.assertEqual(axes["rank_scope"]["mpi_ranks"], 2)
            self.assertFalse(axes["fair_comparison"])
            self.assertFalse(axes["correctness_proof"])

    def test_pool_header_requires_exact_geometry(self):
        header = bytearray(72)
        struct.pack_into("<II", header, 0, 0xBADF5C01, 2)
        struct.pack_into("<II", header, 16, MODULE.EXTENT_PAGE_BYTES, MODULE.EXTENT_DESCRIPTOR_BYTES)
        struct.pack_into("<Q", header, 24, MODULE.POOL_DESCRIPTOR_COUNT)
        struct.pack_into("<Q", header, 32, MODULE.POOL_HEADER_BYTES)
        struct.pack_into("<Q", header, 40, MODULE.POOL_DATA_BYTES)
        struct.pack_into("<Q", header, 48, 7)
        struct.pack_into("<Q", header, 56, 256)
        struct.pack_into("<Q", header, 64, 1)
        record = MODULE.decode_pool_header(bytes(header), MODULE.POOL_BYTES)
        self.assertEqual(record["live_extents"], 1)
        self.assertEqual(record["allocated_pages"], 256)
        with self.assertRaises(MODULE.RunnerError):
            MODULE.decode_pool_header(bytes(header), MODULE.POOL_BYTES - 1)

    def test_rank_environment_is_explicit_and_preloads_interceptor(self):
        values = MODULE.workload_rank_environment(
            {
                "BADFS_POSIX_DATA_PATH": "lifecycle",
                "LD_LIBRARY_PATH": "/runtime/lib",
                "RUST_LOG": "warn",
                "UNRELATED_SECRET": "must-not-appear",
            },
            Path("/runtime/lib/libbadfs_intercept.so"),
        )
        self.assertIn("BADFS_POSIX_DATA_PATH=lifecycle", values)
        self.assertIn("LD_PRELOAD=/runtime/lib/libbadfs_intercept.so", values)
        self.assertFalse(any("UNRELATED_SECRET" in value for value in values))

    def test_mpi_runtime_uses_supported_local_transport_and_pmix_modules(self):
        environment = MODULE.mpi_runtime_environment()
        self.assertEqual(environment["OMPI_MCA_btl"], "self,tcp,vader")
        self.assertEqual(environment["PMIX_MCA_gds"], "hash")
        self.assertEqual(environment["PMIX_MCA_psec"], "native")

    def test_fresh_namespace_root_uses_the_real_server_identity(self):
        args = MODULE.argparse.Namespace(server_port=3345, run_id="semantic-run")
        with (
            mock.patch.object(MODULE.os, "geteuid", return_value=1234),
            mock.patch.object(MODULE.os, "getegid", return_value=5678),
        ):
            environment = MODULE.server_environment(
                args,
                None,
                data_dir=Path("/runtime/server"),
                pool=Path("/runtime/lifecycle.pool"),
                trace=Path("/runtime/trace.jsonl"),
                region_id="0123456789abcdef0123456789abcdef",
            )
        self.assertEqual(environment["BADFS_ROOT_UID"], "1234")
        self.assertEqual(environment["BADFS_ROOT_GID"], "5678")
        self.assertEqual(environment["BADFS_ROOT_MODE"], "0755")

    def test_directory_smoke_preloads_interceptor_without_rank_summary(self):
        args = MODULE.argparse.Namespace(claim="native-riscv64-file-backed")
        paths = MODULE.argparse.Namespace(
            directory_smoke=Path("/runtime/posix_directory_smoke.py"),
            intercept=Path("/runtime/libbadfs_intercept.so"),
        )
        completed = {
            "rc": 0,
            "stdout": json.dumps(
                {
                    "schema_version": "badfs.posix.directory-smoke.v1",
                    "realpath": "/runtime/namespace/directory-smoke",
                    "entry": "payload.bin",
                    "size": 0,
                    "cleaned": True,
                }
            )
            + "\n",
            "stderr": "",
        }
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "directory-smoke.log"
            with mock.patch.object(
                MODULE, "command_result", return_value=completed
            ) as execute:
                record = MODULE.run_directory_smoke(
                    args,
                    paths,
                    {
                        "BADFS_POSIX_TRACE_DIR": "/runtime/rank-summaries",
                        "RUST_LOG": "warn",
                    },
                    Path("/runtime/namespace"),
                    output,
                )
        launched_environment = execute.call_args.kwargs["env"]
        self.assertNotIn("BADFS_POSIX_TRACE_DIR", launched_environment)
        self.assertEqual(
            launched_environment["LD_PRELOAD"], "/runtime/libbadfs_intercept.so"
        )
        self.assertTrue(record["record"]["cleaned"])

    def test_owned_cleanup_rejects_wrong_token_and_removes_exact_root(self):
        with tempfile.TemporaryDirectory() as temporary:
            run_root = Path(temporary) / "owned-run"
            run_root.mkdir()
            marker = {
                "schema_version": MODULE.OWNERSHIP_SCHEMA,
                "token": "correct",
                "run_root": str(run_root),
            }
            MODULE.write_json(run_root / ".badfs-lifecycle-io500-owned.json", marker)
            with self.assertRaises(MODULE.RunnerError):
                MODULE.cleanup_owned_run(run_root, "wrong")
            self.assertTrue(run_root.is_dir())
            result = MODULE.cleanup_owned_run(run_root, "correct")
            self.assertTrue(result["absent"])

    def test_product_artifacts_use_semantic_names(self):
        root = SCRIPT.parents[1]
        paths = (
            SCRIPT,
            SCRIPT.with_suffix(".sh"),
            MODULE.CONFIG_SOURCE,
            MODULE.DIRECTORY_SMOKE_SOURCE,
            root / "badfs-bench/src/main.rs",
            root / "badfs-client/src/lib.rs",
            root / "badfs-intercept/src/lib.rs",
            root / "badfs-server/src/rpc.rs",
        )
        text = "\n".join(path.read_text(encoding="utf-8") for path in paths).lower()
        for letter in "abcde":
            for separator in (" ", "_", "-"):
                self.assertNotIn("phase" + separator + letter, text)


if __name__ == "__main__":
    unittest.main()
