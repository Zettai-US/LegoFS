import importlib.util
import os
import subprocess
import time
import copy
import json
import hashlib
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
            "trusted_direct_read_bytes",
            "trusted_direct_write_ops",
            "trusted_direct_write_bytes",
            "blob_read_ops",
            "blob_read_bytes",
            "blob_write_ops",
            "blob_write_bytes",
        )
    }
    audit = {
        "published_ranges": 0,
        "pending_operations": 0,
        "pending_arena_slots": 0,
        "quarantined_extents": 0,
        "reusable_extents": 0,
        "backend_live_extents": 0,
        "extent_states": {},
        "trace_events": 0,
        "trace_barriers": 0,
        "trace_durable": False,
    }
    if not fresh:
        fabric.update(
            {
                "trusted_direct_write_ops": 4,
                "trusted_direct_write_bytes": 8192,
                "trusted_direct_read_ops": 3,
                "trusted_direct_read_bytes": 4096,
                "blob_read_ops": 0,
                "blob_read_bytes": 0,
                "blob_write_ops": 2,
                "blob_write_bytes": 7998,
            }
        )
        audit.update(
            {
                "published_ranges": 1,
                "backend_live_extents": 2,
                "extent_states": {"11": "published", "12": "retired"},
                "trace_events": 9,
            }
        )
    return {
        "schema_version": "legofs.lifecycle.inspection.v1",
        "server": 0,
        "fabric": fabric,
        "audit": audit,
    }


def trace_event(sequence, name, *, operation=1, result="pending"):
    return {
        "schema_version": "legofs.lifecycle.v1",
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
        "grant_direct_read",
        "release_direct_read",
    )
    events = []
    for sequence, name in enumerate(names, 1):
        operation = 0 if name in ("grant_direct_read", "release_direct_read") else 1
        result = "success" if name == "publish" else "pending"
        event = trace_event(sequence, name, operation=operation, result=result)
        if name == "grant_direct_read":
            event.update(result="success", error="read_only")
        elif name == "release_direct_read":
            event.update(result="success", error="unmap_ack_not_revoke")
        events.append(event)
    return events


def write_trace(path, events):
    path.write_text(
        "".join(json.dumps(event, sort_keys=True) + "\n" for event in events),
        encoding="utf-8",
    )


def posix_stats(value=1):
    return {
        "open_ops": value,
        "realpath_ops": value,
        "read_ops": value,
        "read_bytes": value,
        "read_size_le_4k_ops": value,
        "read_size_4k_to_64k_ops": 0,
        "read_size_64k_to_1m_ops": 0,
        "read_size_gt_1m_ops": 0,
        "read_max_bytes": value,
        "write_ops": value,
        "write_bytes": value,
        "write_size_le_4k_ops": value,
        "write_size_4k_to_64k_ops": 0,
        "write_size_64k_to_1m_ops": 0,
        "write_size_gt_1m_ops": 0,
        "write_max_bytes": value,
        "sync_ops": value,
        "close_ops": value,
        "rename_ops": 0,
        "truncate_ops": 0,
        "unlink_ops": value,
        "direct_read_cache_hits": 0,
        "direct_read_cache_misses": 0,
        "direct_read_cache_cold_bypasses": 0,
        "direct_read_cache_invalidations": 0,
        "direct_read_descriptor_loads": 0,
        "direct_read_data_maps": 0,
        "direct_read_region_mmap_calls": value,
        "direct_read_dynamic_mmap_calls": 0,
        "direct_read_acquire_rpcs": 0,
        "direct_read_acquire_ns": 0,
        "direct_read_release_rpcs": 0,
        "direct_read_release_leases": 0,
        "direct_read_release_ns": 0,
        "direct_read_snapshot_acquire_rpcs": 0,
        "direct_read_snapshot_entries": 0,
        "direct_read_snapshot_acquire_ns": 0,
        "direct_read_snapshot_release_rpcs": 0,
        "direct_read_snapshot_release_ns": 0,
        "lifecycle_metadata_lookup_rpcs": 0,
        "lifecycle_metadata_lookup_ns": 0,
        "lifecycle_metadata_update_rpcs": 0,
        "lifecycle_metadata_update_ns": 0,
        "lifecycle_metadata_readback_rpcs": 0,
        "lifecycle_metadata_readback_ns": 0,
        "lifecycle_file_info_rpcs": 0,
        "lifecycle_file_info_ns": 0,
        "lifecycle_operation_id_grant_rpcs": 0,
        "lifecycle_operation_id_grant_ns": 0,
        "lifecycle_blob_read_rpcs": 0,
        "lifecycle_blob_read_ns": 0,
        "lifecycle_blob_write_rpcs": 0,
        "lifecycle_blob_write_ns": 0,
        "lifecycle_direct_write_prepare_rpcs": 0,
        "lifecycle_direct_write_prepare_ns": 0,
        "lifecycle_direct_write_finish_rpcs": 0,
        "lifecycle_direct_write_finish_ns": 0,
        "lifecycle_write_arena_acquire_rpcs": 0,
        "lifecycle_write_arena_acquire_ns": 0,
        "lifecycle_write_arena_commit_rpcs": 0,
        "lifecycle_write_arena_commit_ns": 0,
        "lifecycle_write_arena_release_rpcs": 0,
        "lifecycle_write_arena_release_ns": 0,
    }


def syscall_classification(handled=1, forbidden=0):
    row = {
        "number": 1,
        "name": "write",
        "handled": handled,
        "rejected": 0,
        "non_legofs_forward": 0,
        "forbidden_legofs_forward": forbidden,
    }
    return {
        "totals": {
            key: row[key]
            for key in (
                "handled",
                "rejected",
                "non_legofs_forward",
                "forbidden_legofs_forward",
            )
        },
        "syscalls": [row] if handled or forbidden else [],
    }


def cxl_posix_record(rank, submitted=4):
    evidence = {
        "authority_id": 0,
        "lane_id": rank,
        "lane_role": "client_fs",
        "format_generation": 10,
        "session_generation": 1,
        "lane_generation": rank + 1,
        "bootstrap_tcp_connections": 1,
        "bootstrap_tcp_exchanges": 1,
        "bootstrap_tcp_bytes": 128,
        "sqe_submitted": submitted,
        "cqe_consumed": submitted,
        "shared_sequences": {
            "sq_produced": submitted,
            "sq_consumed": submitted,
            "cq_produced": submitted,
            "cq_consumed": submitted,
        },
        "authority_timing": {
            "sqe_consumed": submitted,
            "cqe_published": submitted,
            "authority_queue_wait_ns": 1,
            "successful_request_poll_ns": 2,
            "dispatcher_backend_ns": 3,
            "completion_publication_wait_ns": 1,
            "cqe_publish_ns": 2,
        },
        "client_timing": {
            "calls": submitted,
            "call_gate_wait_ns": 1,
            "syscall_prepare_ns": 1,
            "sq_credit_wait_ns": 1,
            "sq_publish_ns": 2,
            "cq_wait_ns": 3,
            "cq_empty_polls": 1,
            "cq_spin_polls": 0,
            "cq_cooperative_yields": 0,
            "cq_timer_sleeps": 1,
        },
        "cursor_mode": "owned",
        "cq_wait_mode": "timer_sleep",
        "direct_metadata_capability": True,
        **{key: 0 for key in MODULE.METADATA_RETRY_COUNTERS + MODULE.METADATA_ADMISSION_COUNTERS},
        "direct_metadata_attempts": 3,
        "direct_metadata_hits": 2,
        "direct_metadata_not_found_hits": 1,
        "direct_metadata_fallback_commands": 0,
        "direct_metadata_fallback_reasons": {},
        "direct_metadata_commands_elided": 3,
        "direct_write_delta_eligibility_checks": 2,
        "direct_write_delta_eligible_windows": 1,
        "direct_write_delta_eligible_records": 2,
        "direct_write_delta_publications": 2,
        "direct_write_ring_publications": 1,
        "direct_write_ring_state": {
            "visible": 2,
            "proof": 1,
            "applied": 2,
            "durable": 2,
            "reclaim": 2,
            "failed_sequence": 0,
        },
        "direct_write_apply_waits": 1,
        "direct_write_apply_wait_yields": 2,
        "direct_write_apply_wait_ns": 3,
        "direct_write_proof_required": 1,
        "direct_write_proof_not_required": 1,
        "direct_write_proofs_published": 1,
        "direct_write_ring_proofs_published": 1,
        "unsupported_serving_calls_after_cxl_ready": 0,
        "filesystem_tcp_requests_after_cxl_ready": 0,
        "legacy_tarpc_calls_after_cxl_ready": 0,
        "blob_tcp_bytes_after_cxl_ready": 0,
        "transport_fallbacks_after_cxl_ready": 0,
    }
    return {
        "schema_version": "legofs.posix.path-summary.v4",
        "pid": 1000 + rank,
        "tid": 1000 + rank,
        "owner": 2000 + rank,
        "mpi_rank": rank,
        "endpoint": rank,
        "intercept_enabled": True,
        "stats": posix_stats(),
        "syscall_classification": syscall_classification(),
        "cxl_serving_evidence": [evidence],
    }
class LifecycleIo500RunnerTests(unittest.TestCase):
    def test_client_error_pattern_rejects_remove_protocol_failures(self):
        for marker in (
            'LEGOFS_REMOVE_FAILURE stage=authority-remove-transport error=Cxl',
            'LEGOFS_REMOVE_METADATA_FAILED stage=cxl-call error=Rejected(71)',
            'LEGOFS_DIRECT_MUTATION_HANDOFF_FAILED stage=client-accept reason=missing',
            'LEGOFS_DIRECT_MUTATION_RETRY_COMPLETE retries=1 last_retry=post-grant-capacity-exhausted',
            'LEGOFS_FIRST_LEGOFS_NON_NOT_FOUND_ERROR syscall=162 errno=5',
            'Process 1: FAILED in POSIX_Sync',
        ):
            with self.subTest(marker=marker):
                self.assertIsNotNone(MODULE.CLIENT_ERROR_PATTERN.search(marker))

    @staticmethod
    def cxl_args(**overrides):
        values = {
            "claim": "cxl-numa-samehost",
            "server_port": 3345,
            "server_count": 1,
            "mpi_ranks": 2,
            "run_id": "giga-native-test",
            "serving_transport": "cxl",
            "durability_profile": "coherent-seal-no-writeback",
            "payload_persistence_owner": "writer-receipt",
            "close_batch_mode": "batched",
            "serving_cursor_mode": "owned",
            "serving_cq_wait_mode": "timer_sleep",
            "serving_max_clients": 64,
            "region_size_gib": 64,
            "server_cpu": 13,
            "client_cpus": "1,7",
            "cpu_node": 0,
            "memory_node": 1,
            "wrong_node": 0,
            "pool_max_extents": MODULE.DEFAULT_LIFECYCLE_MAX_EXTENTS,
            "lifecycle_trace": "full",
            "client_read_cache": "on",
            "read_cache_entries": MODULE.DEFAULT_READ_CACHE_ENTRIES,
            "write_arena_slots": MODULE.DEFAULT_WRITE_ARENA_SLOTS,
            "timeout": 10,
        }
        values.update(overrides)
        return MODULE.argparse.Namespace(**values)

    @staticmethod
    def runtime_paths():
        return MODULE.argparse.Namespace(
            intercept=Path("/opt/giga-native/lib/liblegofs_intercept.so"),
            numactl=Path("/usr/bin/numactl"),
            rank_launcher=Path("/opt/legofs/scripts/giga_native_rank.py"),
            env=Path("/usr/bin/env"),
            io500=Path("/opt/giga-native/bin/io500"),
            mpirun=Path("/usr/bin/mpirun.openmpi"),
        )

    def test_placement_command_evidence_survives_missing_verifier_output(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            output = directory / "pool-placement.json"
            paths = MODULE.argparse.Namespace(
                placement_verifier=directory / "verify.py"
            )
            command_result = {
                "rc": 2,
                "stdout": "",
                "stderr": "ERROR: move_pages query failed\n",
            }
            with mock.patch.object(MODULE, "command_result", return_value=command_result):
                result = MODULE.run_placement(
                    paths,
                    directory / "cxl-region",
                    1,
                    output,
                    1,
                    4096,
                    8192,
                )
            self.assertEqual(result["rc"], 2)
            self.assertIsNone(result["record"])
            evidence = json.loads(
                (directory / "pool-placement-command.json").read_text(
                    encoding="utf-8"
                )
            )
            self.assertEqual(evidence["stderr"], command_result["stderr"])
            self.assertFalse(evidence["output_created"])
            self.assertEqual(
                MODULE.placement_rejection_detail(result),
                "rc=2 ERROR: move_pages query failed",
            )

    def test_placement_witness_uses_live_extents_not_reserved_pages(self):
        snapshot = {"allocated_pages": 298612, "live_extents": 9172}
        self.assertEqual(MODULE.placement_minimum_data_pages(snapshot), 9172)
        for invalid in (
            {"allocated_pages": 1, "live_extents": 0},
            {"allocated_pages": 1, "live_extents": 2},
        ):
            with self.subTest(snapshot=invalid):
                with self.assertRaises(MODULE.RunnerError):
                    MODULE.placement_minimum_data_pages(invalid)

    def test_build_identity_rejects_changed_artifact_or_source(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "source.rs"
            artifact = root / "server"
            source.write_bytes(b"source")
            artifact.write_bytes(b"binary")
            manifest_bytes = (hashlib.sha256(source.read_bytes()).hexdigest() + "  source.rs\n").encode()
            (root / "source-files.sha256").write_bytes(manifest_bytes)
            manifest = root / "build-manifest.json"
            manifest.write_text(json.dumps({"schema_version": "giga.native-build.v1",
                "source_root": str(root), "source_manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
                "artifacts": {"server": {"path": str(artifact), "sha256": hashlib.sha256(artifact.read_bytes()).hexdigest()}}}))
            MODULE.validate_build_manifest(manifest, {"server": artifact})
            source.write_bytes(b"changed source")
            with self.assertRaisesRegex(MODULE.RunnerError, "source changed"):
                MODULE.validate_build_manifest(manifest, {"server": artifact})
            source.write_bytes(b"source")
            artifact.write_bytes(b"changed binary")
            with self.assertRaisesRegex(MODULE.RunnerError, "artifact identity"):
                MODULE.validate_build_manifest(manifest, {"server": artifact})

    def test_current_receipt_gate_rejects_incomplete_or_wrong_protocol(self):
        audit = {
            "payload_persistence_owner": "WRITER_RECEIPT",
            "deferred_payload_dependencies_created": 7,
            "deferred_payload_dependencies_completed": 7,
            "writer_payload_dependencies_completed": 7,
            "host_persist_receipts_accepted": 7,
            "pending_payload_dependencies": 0, "pending_payload_bytes": 0,
            "host_persist_receipts_rejected": 0, "host_persist_receipts_duplicate": 0,
            "visibility_durability": {"provider_profile": "COHERENT_SEAL_NO_WRITEBACK",
                                      "v_to_d_lag": 0, "visible_sequence": 11, "durable_sequence": 11},
        }
        self.assertTrue(MODULE.validate_current_protocol({"audit": audit})["accepted"])
        for key, value in (("payload_persistence_owner", "AUTHORITY_BI_ACQUIRE"),
                           ("deferred_payload_dependencies_completed", 6),
                           ("writer_payload_dependencies_completed", 6),
                           ("pending_payload_dependencies", 1),
                           ("host_persist_receipts_rejected", 1),
                           ("host_persist_receipts_duplicate", 1)):
            with self.subTest(key=key), self.assertRaises(MODULE.RunnerError):
                MODULE.validate_current_protocol({"audit": {**audit, key: value}})
        incomplete = copy.deepcopy(audit)
        incomplete["visibility_durability"]["durable_sequence"] = 10
        with self.assertRaises(MODULE.RunnerError):
            MODULE.validate_current_protocol({"audit": incomplete})

    def test_current_packed_partition_includes_small_cells_and_general_area(self):
        geometry = MODULE.partition_pool_geometry(60 * MODULE.GIB, 524288, small_segment_count=2048)
        self.assertEqual(geometry.layout_version, 7)
        self.assertEqual(geometry.file_bytes, 60 * MODULE.GIB)
        self.assertEqual(geometry.small_area_bytes, 4 * MODULE.GIB)
        self.assertEqual(geometry.general_data_offset + geometry.data_bytes, geometry.file_bytes)
        self.assertEqual(geometry.publication_descriptor_count, 524288 + 2048 * 512)
        with self.assertRaises(MODULE.RunnerError):
            MODULE.partition_pool_geometry(4 * MODULE.GIB, 524288, small_segment_count=2048)

    def test_authority_idle_policy_rejects_wrong_mode_and_counter_reset(self):
        policy = "LEGOFS_CXL_EXECUTION_POLICY mode=runnable-poll idle_wait_mode=cooperative_yield\n"
        row = "LEGOFS_CXL_AUTHORITY_IDLE mode=cooperative_yield cumulative=true waits=50 wait_ns=100 elapsed_ns=500 sqe_polled=4 completed=3\n"
        result = MODULE.validate_authority_idle_policy(policy + row, "cooperative_yield")
        self.assertEqual(result["snapshots"][0]["waits"], 50)
        for text, mode in [(policy + row, "timer_sleep"), (row, "cooperative_yield"),
                           (policy + row + row.replace("waits=50", "waits=1"), "cooperative_yield")]:
            with self.assertRaises(MODULE.RunnerError):
                MODULE.validate_authority_idle_policy(text, mode)

    def test_runtime_worker_override_is_explicit_not_inherited(self):
        with mock.patch.dict(os.environ, {"LEGOFS_SERVER_RUNTIME_WORKERS": "63"}):
            for workers in (1, 4):
                environment = MODULE.server_environment(
                    self.cxl_args(server_runtime_workers=workers), self.runtime_paths(),
                    data_dir=Path("/run/server"), pool=Path("/dev/shm/run/cxl-region"),
                    trace=Path("/bundle/trace"))
                self.assertEqual(environment["LEGOFS_SERVER_RUNTIME_WORKERS"], str(workers))

    def test_cxl_server_environment_uses_whole_shared_region(self):
        args = self.cxl_args()
        environment = MODULE.server_environment(
            args,
            self.runtime_paths(),
            data_dir=Path("/run/server"),
            pool=Path("/dev/shm/run/cxl-region"),
            trace=Path("/bundle/trace"),
        )
        self.assertEqual(environment["LEGOFS_SERVING_TRANSPORT"], "cxl")
        self.assertEqual(environment["LEGOFS_SERVER_RUNTIME_WORKERS"], "4")
        self.assertEqual(environment["LEGOFS_SERVING_AUTHORITY_WAIT_MODE"], "timer_sleep")
        self.assertEqual(environment["LEGOFS_LIFECYCLE_DURABILITY_PROFILE"], "coherent_seal_no_writeback")
        self.assertEqual(environment["LEGOFS_PAYLOAD_PERSISTENCE_OWNER"], "writer_receipt")
        self.assertEqual(environment["LEGOFS_LIFECYCLE_CLOSE_BATCH"], "1")
        self.assertEqual(environment["LEGOFS_WRITER_PERSIST_PROVIDER"], "msync")
        self.assertEqual(
            environment["LEGOFS_LIFECYCLE_REGION_SIZE"], str(64 * MODULE.GIB)
        )
        self.assertEqual(environment["LEGOFS_LIFECYCLE_POOL_OFFSET"], "0")
        self.assertEqual(
            environment["LEGOFS_LIFECYCLE_POOL_SIZE"], str(64 * MODULE.GIB)
        )
        self.assertEqual(environment["LEGOFS_SERVER_COUNT"], "1")
        self.assertEqual(environment["LEGOFS_SERVER_INDEX"], "0")
        self.assertEqual(environment["LEGOFS_LIFECYCLE_BLOB"], "0")
        self.assertEqual(environment["LEGOFS_LIFECYCLE_DIRECT_REQUIRED"], "1")
        self.assertEqual(environment["LEGOFS_LIFECYCLE_REGULAR_FILE_MODEL"], "1")
        self.assertEqual(environment["LEGOFS_START_MODE"], "genesis")
        self.assertEqual(
            environment["RUST_LOG"], "warn,legofs_server=info,tarpc=error"
        )

    def test_cxl_client_environment_leaves_endpoint_to_rank_launcher(self):
        args = self.cxl_args()
        environment = MODULE.client_environment(
            args,
            self.runtime_paths(),
            base_path=Path("/legofs"),
            pools=[Path("/dev/shm/run/cxl-region")],
            posix_trace_dir=Path("/bundle/posix"),
        )
        self.assertEqual(environment["LEGOFS_SERVING_TRANSPORT"], "cxl")
        self.assertEqual(environment["LEGOFS_LIFECYCLE_DURABILITY_PROFILE"], "coherent_seal_no_writeback")
        self.assertEqual(environment["LEGOFS_PAYLOAD_PERSISTENCE_OWNER"], "writer_receipt")
        self.assertEqual(environment["LEGOFS_LIFECYCLE_CLOSE_BATCH"], "1")
        self.assertEqual(environment["LEGOFS_WRITER_PERSIST_PROVIDER"], "msync")
        self.assertEqual(
            environment["LEGOFS_LIFECYCLE_DEVICES"], "/dev/shm/run/cxl-region"
        )
        self.assertNotIn("LEGOFS_LIFECYCLE_DEVICE", environment)
        self.assertNotIn("LEGOFS_CLIENT_ENDPOINT_ID", environment)
        self.assertEqual(environment["LEGOFS_LIFECYCLE_BLOB"], "0")
        self.assertEqual(environment["LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED"], "1")
        self.assertEqual(environment["LEGOFS_LIFECYCLE_REGULAR_FILE_MODEL"], "1")

    def test_cxl_topology_is_fail_closed(self):
        MODULE.validate_native_cxl_topology(self.cxl_args())
        rejected = (
            self.cxl_args(server_count=2),
            self.cxl_args(mpi_ranks=1),
            self.cxl_args(client_cpus="1,1"),
            self.cxl_args(client_cpus="1,13"),
            self.cxl_args(region_size_gib=0),
            self.cxl_args(serving_max_clients=2),
        )
        for args in rejected:
            with self.subTest(args=args):
                with self.assertRaises(MODULE.RunnerError):
                    MODULE.validate_native_cxl_topology(args)

    def test_reviewed_three_client_topology_uses_four_distinct_llcs(self):
        args = self.cxl_args(
            mpi_ranks=3,
            server_cpu=19,
            client_cpus="1,7,13",
        )
        llcs = {1: 0, 7: 1, 13: 2, 19: 3}
        with mock.patch.object(MODULE, "cpu_llc_id", side_effect=llcs.__getitem__), mock.patch.object(
            MODULE, "read_optional", side_effect=lambda p: "0" if p.name == "physical_package_id" else p.parts[-3][3:]
        ):
            result = MODULE.requested_giga_cpu_llcs(args)
        self.assertTrue(result["accepted"])
        self.assertEqual(
            [(entry["role"], entry["llc_id"]) for entry in result["roles"]],
            [("client0", 0), ("client1", 1), ("client2", 2), ("server0", 3)],
        )

    def test_server_cpu_set_must_stay_inside_the_reviewed_server_llc(self):
        args = self.cxl_args(
            mpi_ranks=3,
            server_cpu=19,
            server_cpus="18,19,20,21,22,23",
            client_cpus="1,7,13",
        )
        llcs = {1: 0, 7: 1, 13: 2, 18: 3, 19: 3, 20: 3, 21: 3, 22: 3, 23: 3}
        with mock.patch.object(MODULE, "cpu_llc_id", side_effect=llcs.__getitem__), mock.patch.object(
            MODULE, "read_optional", side_effect=lambda p: "0" if p.name == "physical_package_id" else p.parts[-3][3:]
        ):
            result = MODULE.requested_giga_cpu_llcs(args)
        self.assertEqual(result["roles"][-1]["requested_cpus"], [18, 19, 20, 21, 22, 23])
        with self.assertRaises(MODULE.RunnerError):
            MODULE.validate_native_cxl_topology(args=self.cxl_args(server_cpus="1,13"))
        with self.assertRaises(MODULE.RunnerError):
            MODULE.requested_server_cpus(self.cxl_args(server_cpus="18,20"))

    def test_ten_clients_share_llcs_but_not_physical_cores(self):
        args = self.cxl_args(mpi_ranks=10, server_cpu=19,
                             server_cpus="18,19,20,21",
                             client_cpus="1,7,13,2,8,14,3,9,15,4")
        with mock.patch.object(MODULE, "cpu_llc_id", side_effect=lambda cpu: cpu // 6), mock.patch.object(
            MODULE, "read_optional", side_effect=lambda p: "0" if p.name == "physical_package_id" else p.parts[-3][3:]
        ):
            result = MODULE.requested_giga_cpu_llcs(args)
            self.assertEqual(len(result["roles"]), 11)
        with mock.patch.object(MODULE, "read_optional", return_value="0"):
            with self.assertRaisesRegex(MODULE.RunnerError, "SMT"):
                MODULE.requested_giga_cpu_llcs(args)
        with mock.patch.object(MODULE, "read_optional", return_value=None):
            with self.assertRaisesRegex(MODULE.RunnerError, "topology"):
                MODULE.requested_giga_cpu_llcs(args)
        args.server_cpus = "18,19,24"
        with self.assertRaisesRegex(MODULE.RunnerError, "physical-core"):
            MODULE.requested_giga_cpu_llcs(args)

    def test_server_cpu_set_prefix_keeps_all_threads_on_one_llc_set(self):
        self.assertEqual(
            MODULE.physical_cpu_set_prefix(
                self.cxl_args(), self.runtime_paths(), (18, 19, 20, 21, 22, 23)
            ),
            [
                "/usr/bin/numactl",
                "--physcpubind=18,19,20,21,22,23",
                "--membind=1",
                "--",
            ],
        )

    def test_physical_cpu_prefix_uses_exact_cpu_and_memory_node(self):
        self.assertEqual(
            MODULE.physical_cpu_prefix(self.cxl_args(), self.runtime_paths(), 13),
            [
                "/usr/bin/numactl",
                "--physcpubind=13",
                "--membind=1",
                "--",
            ],
        )

    def test_shared_region_is_sparse_fresh_and_exact_size(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "cxl-region"
            record = MODULE.provision_shared_region(path, 3 * MODULE.EXTENT_PAGE_BYTES)
            self.assertEqual(path.stat().st_size, 3 * MODULE.EXTENT_PAGE_BYTES)
            self.assertEqual(record["path"], str(path))
            self.assertEqual(record["size"], 3 * MODULE.EXTENT_PAGE_BYTES)
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            with self.assertRaises(MODULE.RunnerError):
                MODULE.provision_shared_region(path, MODULE.EXTENT_PAGE_BYTES)

    def test_cxl_host_capacity_covers_the_whole_shared_region(self):
        args = self.cxl_args()
        snapshot = {
            "architecture": "x86_64",
            "run_disk": {"free": 64 * MODULE.GIB + 512 * MODULE.MIB},
            "allowed_root_disk": {"free": 512 * MODULE.MIB},
            "run_filesystem": {"filesystem": "tmpfs"},
            "cxl_mem0_ram_size": "0x2000000000",
            "cxl_mem0_pmem_size": "0x0",
            "online_nodes": "0-1",
            "allowed_memories": [0, 1],
            "allowed_cpus": [1, 7, 13],
        }

        def node_inventory(path):
            if "node0" in str(path):
                return "0-47"
            if "node1" in str(path):
                return ""
            return None

        with mock.patch.object(MODULE, "read_optional", side_effect=node_inventory):
            MODULE.validate_host(args, snapshot)
            snapshot["run_disk"]["free"] -= 1
            with self.assertRaisesRegex(MODULE.RunnerError, "safety margin"):
                MODULE.validate_host(args, snapshot)

    def test_native_watchdog_ignores_duplicate_and_auxiliary_progress(self):
        watchdog = MODULE.NativePhaseWatchdog()
        watchdog.observe("IO500 version test\n[RESULT] ior-easy-", 0)
        watchdog.observe("write 1.0 GiB/s : time 5.0 seconds\n", 5)
        self.assertEqual(watchdog.completed, {"ior-easy-write"})
        watchdog.observe("[RESULT] ior-easy-write 1.0 GiB/s : time 5.0 seconds\n", 500)
        with self.assertRaisesRegex(MODULE.RunnerError, "no phase progress"):
            watchdog.observe("timestamp 1.0 kIOPS : time 1.0 seconds\n", 606)
        with self.assertRaisesRegex(MODULE.RunnerError, "exceeded"):
            MODULE.NativePhaseWatchdog().observe("ior-hard-read 1.0 GiB/s : time 601 seconds\n", 0)

    def test_mpi_cleanup_reaps_session_after_launcher_exit(self):
        with tempfile.TemporaryDirectory() as temporary:
            ready = Path(temporary) / "ready"
            child_code = ("import signal,time,pathlib; signal.signal(signal.SIGTERM,signal.SIG_IGN); "
                          f"pathlib.Path({str(ready)!r}).write_text('ready'); time.sleep(60)")
            parent_code = f"import subprocess,sys,time; subprocess.Popen([sys.executable,'-c',{child_code!r}]); time.sleep(0.2)"
            process = subprocess.Popen([sys.executable, "-c", parent_code], start_new_session=True)
            birth = int(Path(f"/proc/{process.pid}/stat").read_text().split(") ", 1)[1].split()[19])
            try:
                deadline = time.monotonic() + 5
                while not ready.exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertTrue(ready.exists())
                process.wait(timeout=5)
                self.assertTrue(MODULE.mpi_session_members(process.pid, birth))
                cleanup = MODULE.stop_mpi_session(process, birth, grace=0.1)
                self.assertTrue(cleanup["absent"])
                self.assertFalse(MODULE.mpi_session_members(process.pid, birth))
            finally:
                MODULE.stop_mpi_session(process, birth, grace=0.1)

    def test_cxl_mpi_command_places_launcher_before_preloaded_application(self):
        args = self.cxl_args()
        paths = self.runtime_paths()
        process = mock.Mock()
        process.wait.return_value = 0
        process.pid = os.getpid()
        with tempfile.TemporaryDirectory() as temporary, mock.patch.object(
            MODULE.subprocess, "Popen", return_value=process
        ), mock.patch.object(MODULE, "stop_mpi_session", return_value={"absent": True}):
            rc, command = MODULE.run_io500(
                args,
                paths,
                {"LEGOFS_SERVING_TRANSPORT": "cxl"},
                config=Path(temporary) / "config.ini",
                workdir=Path(temporary),
                log=Path(temporary) / "io500.log",
            )
        self.assertEqual(rc, 0)
        launcher_index = command.index(str(paths.rank_launcher))
        separator_index = command.index("--", launcher_index)
        env_index = command.index(str(paths.env), separator_index)
        preload_index = next(
            index for index, value in enumerate(command) if value.startswith("LD_PRELOAD=")
        )
        self.assertLess(launcher_index, separator_index)
        self.assertLess(separator_index, env_index)
        self.assertLess(env_index, preload_index)
        self.assertIn("--bind-to", command)
        self.assertIn("none", command)

    def test_parse_cxl_server_layout_reads_data_partition(self):
        record = MODULE.parse_cxl_server_layout(
            "LEGOFS_SERVER_INIT_STAGE=cxl_bootstrap_bound address=127.0.0.1:3345 "
            "authority=0 region=9 layout_digest=12 data_pool_offset=701497344 "
            "data_pool_length=68017979392\n"
        )
        self.assertEqual(
            record,
            {
                "data_pool_offset": 701497344,
                "data_pool_length": 68017979392,
            },
        )
        with self.assertRaises(MODULE.RunnerError):
            MODULE.parse_cxl_server_layout("")
        with self.assertRaises(MODULE.RunnerError):
            MODULE.parse_cxl_server_layout(
                "LEGOFS_SERVER_INIT_STAGE=cxl_bootstrap_bound address=x authority=0 "
                "region=1 layout_digest=2 data_pool_offset=4096 data_pool_length=4096\n"
                "LEGOFS_SERVER_INIT_STAGE=cxl_bootstrap_bound address=x authority=0 "
                "region=1 layout_digest=2 data_pool_offset=4096 data_pool_length=4096\n"
            )

    def test_pool_snapshot_can_start_inside_shared_region(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "region"
            with path.open("wb") as output:
                output.truncate(MODULE.EXTENT_PAGE_BYTES + MODULE.POOL_BYTES)
            header = bytearray(128)
            struct.pack_into(
                "<II", header, 0, 0xBADF5C01, MODULE.POOL_LAYOUT_VERSION
            )
            struct.pack_into(
                "<II",
                header,
                16,
                MODULE.EXTENT_PAGE_BYTES,
                MODULE.EXTENT_DESCRIPTOR_BYTES,
            )
            struct.pack_into("<Q", header, 24, MODULE.POOL_DESCRIPTOR_COUNT)
            struct.pack_into("<Q", header, 32, MODULE.POOL_HEADER_BYTES)
            struct.pack_into("<Q", header, 40, MODULE.POOL_DATA_BYTES)
            struct.pack_into("<Q", header, 48, 7)
            struct.pack_into("<Q", header, 56, 256)
            struct.pack_into("<Q", header, 64, 1)
            struct.pack_into(
                "<Q", header, 104, MODULE.POOL_PUBLICATION_DESCRIPTOR_OFFSET
            )
            struct.pack_into("<Q", header, 112, MODULE.PUBLICATION_DESCRIPTOR_BYTES)
            struct.pack_into("<Q", header, 120, MODULE.POOL_DESCRIPTOR_COUNT)
            with path.open("r+b", buffering=0) as output:
                output.seek(MODULE.EXTENT_PAGE_BYTES)
                output.write(header)
            record = MODULE.pool_snapshot(
                path,
                MODULE.DEFAULT_POOL_GEOMETRY,
                pool_offset=MODULE.EXTENT_PAGE_BYTES,
                pool_length=MODULE.POOL_BYTES,
            )
        self.assertEqual(record["allocated_pages"], 256)
        self.assertEqual(record["pool_offset"], MODULE.EXTENT_PAGE_BYTES)
        self.assertEqual(record["region_file_size"], MODULE.POOL_BYTES + 4096)

    def test_cxl_lane_evidence_is_balanced_and_post_ready_socket_free(self):
        records = [cxl_posix_record(0), cxl_posix_record(1)]
        summary = MODULE.validate_cxl_serving_records(
            records, 2, "owned", "timer_sleep"
        )
        self.assertEqual(summary["sqe_submitted"], 8)
        self.assertEqual(summary["cqe_consumed"], 8)
        self.assertEqual(summary["bootstrap_tcp_connections"], 2)
        self.assertEqual(summary["direct_metadata_commands_elided"], 6)
        self.assertEqual(summary["direct_write_delta_publications"], 4)
        self.assertEqual(summary["direct_write_ring_publications"], 2)
        self.assertEqual(summary["direct_write_proofs_published"], 2)
        self.assertEqual(summary["direct_write_ring_proofs_published"], 2)
        self.assertEqual(summary["direct_read_region_mmap_calls"], 2)
        self.assertEqual(summary["direct_read_dynamic_mmap_calls"], 0)

        mutations = (
            ("forbidden", lambda rows: rows[0]["cxl_serving_evidence"][0].__setitem__(
                "filesystem_tcp_requests_after_cxl_ready", 1
            )),
            ("endpoint", lambda rows: rows[0].__setitem__("endpoint", 9)),
            ("bootstrap", lambda rows: rows[0]["cxl_serving_evidence"][0].__setitem__(
                "bootstrap_tcp_connections", 2
            )),
            ("sequence", lambda rows: rows[0]["cxl_serving_evidence"][0][
                "shared_sequences"
            ].__setitem__("cq_consumed", 3)),
            ("metadata", lambda rows: rows[0]["cxl_serving_evidence"][0].__setitem__(
                "direct_metadata_fallback_commands", 1
            )),
            ("write delta", lambda rows: rows[0]["cxl_serving_evidence"][0].__setitem__(
                "direct_write_delta_publications", 1
            )),
            ("write ring", lambda rows: rows[0]["cxl_serving_evidence"][0].__setitem__(
                "direct_write_ring_publications", 0
            )),
            ("write ring state", lambda rows: rows[0]["cxl_serving_evidence"][0][
                "direct_write_ring_state"
            ].__setitem__("durable", 1)),
            ("write proof", lambda rows: rows[0]["cxl_serving_evidence"][0].__setitem__(
                "direct_write_proofs_published", 3
            )),
            ("completion", lambda rows: rows[0]["cxl_serving_evidence"][0].__setitem__(
                "cqe_consumed", 3
            )),
            ("region mmap", lambda rows: rows[0]["stats"].__setitem__(
                "direct_read_region_mmap_calls", 0
            )),
            ("dynamic mmap", lambda rows: rows[0]["stats"].__setitem__(
                "direct_read_dynamic_mmap_calls", 1
            )),
        )
        for name, mutate in mutations:
            changed = copy.deepcopy(records)
            mutate(changed)
            with self.subTest(name=name), self.assertRaises(MODULE.RunnerError):
                MODULE.validate_cxl_serving_records(
                    changed, 2, "owned", "timer_sleep"
                )

    def test_cpu_llc_evidence_requires_exact_distinct_mapping_and_overlap(self):
        server = {
            "role": "server0",
            "requested_cpu": 13,
            "allowed_cpus": [13],
            "llc_id": 2,
        }
        clients = [
            {
                "role": "client0",
                "rank": 0,
                "requested_cpu": 1,
                "allowed_cpus": [1],
                "llc_id": 0,
                "begin_ns": 10,
                "end_ns": 30,
                "rc": 0,
            },
            {
                "role": "client1",
                "rank": 1,
                "requested_cpu": 7,
                "allowed_cpus": [7],
                "llc_id": 1,
                "begin_ns": 20,
                "end_ns": 40,
                "rc": 0,
            },
        ]
        result = MODULE.validate_cpu_llc_placement(self.cxl_args(), server, clients)
        self.assertEqual(result["client_overlap_ns"], 10)
        clients[1]["llc_id"] = 0
        with self.assertRaises(MODULE.RunnerError):
            MODULE.validate_cpu_llc_placement(self.cxl_args(), server, clients)

    def test_config_has_fixed_semantics_tasks_and_geometry(self):
        record = MODULE.validate_config_source(MODULE.CONFIG_SOURCE)
        self.assertEqual(record["tasks"], list(MODULE.EXPECTED_TASKS))
        self.assertEqual(record["profile"], "quick")
        find_record = MODULE.validate_config_source(MODULE.FIND_VALID_CONFIG_SOURCE)
        self.assertEqual(find_record["profile"], "find-valid")
        self.assertEqual(find_record["stonewall_seconds"], 15)
        capacity_safe_5s = MODULE.validate_config_source(
            MODULE.CAPACITY_SAFE_5S_CONFIG_SOURCE
        )
        self.assertEqual(
            capacity_safe_5s["profile"], "capacity-safe-extended-5s"
        )
        self.assertEqual(capacity_safe_5s["stonewall_seconds"], 5)
        capacity_safe = MODULE.validate_config_source(
            MODULE.CAPACITY_SAFE_CONFIG_SOURCE
        )
        self.assertEqual(
            capacity_safe["profile"], "capacity-safe-extended-20s"
        )
        self.assertEqual(capacity_safe["stonewall_seconds"], 20)
        official = MODULE.validate_config_source(MODULE.OFFICIAL_CONFIG_SOURCE)
        self.assertEqual(official["profile"], "official-extended-300s")
        self.assertEqual(official["stonewall_seconds"], 300)
        self.assertEqual(MODULE.LIFECYCLE_MAX_EXTENTS, 524288)
        self.assertEqual(MODULE.POOL_DATA_BYTES, 2 * 1024 * 1024 * 1024)

    def test_matched_scaling_profile_is_bounded_and_keeps_all_phases(self):
        source = MODULE.CONFIG_SOURCE.with_name("namespace-io500-scaling22.ini")
        record = MODULE.validate_config_source(source)
        self.assertEqual(record["profile"], "matched-scaling-extended-5s")
        self.assertEqual(record["tasks"], list(MODULE.EXPECTED_TASKS))
        changes = [("ior-rnd4K", "legofs-segment-count", "10000000"),
                   ("ior-easy-write", "legofs-fixed-work", "FALSE"),
                   ("mdworkbench", "filesPerProc", ""),
                   ("ior-hard-read", "run", "FALSE")]
        with tempfile.TemporaryDirectory() as directory:
            for section, option, value in changes:
                with self.subTest(section=section, option=option):
                    config = MODULE.config_parser(source)
                    config[section][option] = value
                    path = Path(directory) / "profile.ini"
                    with path.open("w") as stream:
                        config.write(stream)
                    with self.assertRaises(MODULE.RunnerError):
                        MODULE.validate_config_source(path)

    def test_large_pool_keeps_descriptor_capacity_independent(self):
        geometry = MODULE.make_pool_geometry(64 * MODULE.GIB, 524_288)
        self.assertEqual(geometry.data_bytes, 64 * MODULE.GIB)
        self.assertEqual(geometry.descriptor_count, MODULE.POOL_DESCRIPTOR_COUNT)
        self.assertEqual(geometry.header_bytes, MODULE.POOL_HEADER_BYTES)
        self.assertEqual(geometry.file_bytes, 64 * MODULE.GIB + MODULE.POOL_HEADER_BYTES)

    def test_packed_geometry_reserves_half_the_payload_and_512_cells_per_segment(self):
        geometry = MODULE.make_packed_pool_geometry(2 * MODULE.GIB, 524_288)
        self.assertEqual(geometry.layout_version, MODULE.PACKED_POOL_LAYOUT_VERSION)
        self.assertEqual(geometry.small_segment_count, 512)
        self.assertEqual(geometry.small_segment_bytes, 2 * MODULE.MIB)
        self.assertEqual(geometry.small_cell_count, 512 * 512)
        self.assertEqual(
            geometry.publication_descriptor_count,
            geometry.small_cell_count + geometry.max_extents,
        )
        self.assertEqual(geometry.small_area_bytes, MODULE.GIB)
        self.assertEqual(geometry.data_bytes, MODULE.GIB)
        self.assertEqual(geometry.file_bytes, geometry.header_bytes + 2 * MODULE.GIB)
        self.assertNotEqual(geometry.format_checksum, 0)

    def test_official_workload_axes_require_a_clean_verifier(self):
        result = {"no_invalid": True}
        verifier = {"rc": 0, "stdout": "[OK] All data is valid!\n", "stderr": ""}
        axes = MODULE.validate_workload_axes(
            0,
            result,
            verifier,
            mpi_ranks=10,
            profile="official-extended-300s",
        )
        self.assertTrue(axes["official_profile"])
        self.assertTrue(axes["fair_comparison"])
        self.assertEqual(axes["rank_scope"]["mpi_ranks"], 10)

    def test_official_workload_axes_reject_invalid_result(self):
        result = {"no_invalid": False}
        verifier = {
            "rc": 1,
            "stdout": "[OK] But this is an invalid run!\n",
            "stderr": "",
        }
        with self.assertRaisesRegex(MODULE.RunnerError, "verifier-clean"):
            MODULE.validate_workload_axes(
                0,
                result,
                verifier,
                mpi_ranks=10,
                profile="official-extended-300s",
            )

    def test_capacity_safe_workload_requires_expected_invalid_verifier(self):
        result = {"no_invalid": False}
        verifier = {
            "rc": 1,
            "stdout": "[OK] But this is an invalid run!\n",
            "stderr": "",
        }
        axes = MODULE.validate_workload_axes(
            0,
            result,
            verifier,
            mpi_ranks=2,
            profile="capacity-safe-extended-20s",
        )
        self.assertFalse(axes["official_profile"])
        self.assertFalse(axes["fair_comparison"])
        self.assertTrue(axes["expected_invalid_diagnosis"])

    def test_effective_config_matches_find_workers_to_mpi_ranks(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "effective.ini"
            MODULE.render_effective_config(
                MODULE.CONFIG_SOURCE,
                output,
                Path(temporary) / "data",
                Path(temporary) / "results",
                1,
            )
            config = MODULE.config_parser(output)
            for section in MODULE.FIND_TASKS:
                self.assertEqual(config.getint(section, "nproc"), 1)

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
            binary.write_bytes(b"prefix\0io500-isc26_v2-1-g01be73b9c52e\0suffix")
            record = MODULE.require_embedded_version(strings, binary)
            self.assertEqual(
                record["accepted"], ["io500-isc26_v2-1-g01be73b9c52e"]
            )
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

    def test_cxl_host_gate_accepts_a_cpu_less_volatile_cxl_node(self):
        args = MODULE.argparse.Namespace(
            claim="cxl-numa-samehost", cpu_node=0, memory_node=1, wrong_node=0
        )
        snapshot = {
            "architecture": "x86_64",
            "run_disk": {"free": MODULE.POOL_BYTES + 512 * MODULE.MIB},
            "allowed_root_disk": {"free": 512 * MODULE.MIB},
            "run_filesystem": {"filesystem": "tmpfs"},
            "cxl_mem0_ram_size": "0x2000000000",
            "cxl_mem0_pmem_size": "0x0",
            "online_nodes": "0-1",
            "allowed_memories": [0, 1],
            "allowed_cpus": [0, 1, 2, 3],
        }

        def node_inventory(path):
            if "node0" in str(path):
                return "0-3"
            if "node1" in str(path):
                return ""
            return None

        with mock.patch.object(MODULE, "read_optional", side_effect=node_inventory):
            MODULE.validate_host(args, snapshot)
            args.memory_node = 0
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

    def test_packed_trace_requires_matching_issued_grant_before_store(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "trace.jsonl"
            events = valid_trace()
            for name in ("grant_small_cell", "store_direct_begin", "store_direct", "persist", "commit", "publish"):
                event = trace_event(0, name, operation=2, result="success" if name == "publish" else "pending")
                event.update(owner=22, extent_id=9, extent_generation=3, lease_epoch=7,
                             mapping_offset=4096, mapping_length=2 * MODULE.MIB)
                events.append(event)
            for sequence, event in enumerate(events, 1): event["seq"] = sequence
            write_trace(path, events)
            self.assertEqual(MODULE.parse_trace(path, "semantic-run")["published_operations"], 2)
            for key in ("owner", "extent_id", "extent_generation", "lease_epoch", "mapping_offset", "mapping_length"):
                broken = copy.deepcopy(events)
                broken[len(valid_trace()) + 1][key] += 1
                write_trace(path, broken)
                with self.subTest(key=key), self.assertRaises(MODULE.RunnerError):
                    MODULE.parse_trace(path, "semantic-run")
            missing = [e for e in events if e["event"] != "grant_small_cell"]
            for sequence, event in enumerate(missing, 1): event["seq"] = sequence
            write_trace(path, missing)
            with self.assertRaises(MODULE.RunnerError):
                MODULE.parse_trace(path, "semantic-run")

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

    def test_trace_rejects_reordered_publish_fault_and_missing_direct_read_release(self):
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

        aggregate_only = inspection_record(fresh=False)
        aggregate_only["audit"]["trace_events"] = 0
        MODULE.validate_final_inspection(aggregate_only, trace_enabled=False)

    def test_multiserver_inspection_preserves_per_server_and_aggregates_counters(self):
        first = inspection_record(fresh=False)
        second = inspection_record(fresh=False)
        second["server"] = 1
        output = "\n".join(
            MODULE.INSPECTION_PREFIX + json.dumps(record)
            for record in (second, first)
        )
        aggregate = MODULE.parse_inspection(output)
        self.assertEqual(len(MODULE.inspection_servers(aggregate)), 2)
        self.assertEqual(aggregate["fabric"]["blob_write_ops"], 4)
        self.assertEqual(aggregate["audit"]["backend_live_extents"], 4)
        self.assertEqual(
            aggregate["audit"]["extent_states"],
            {
                "0:11": "published",
                "0:12": "retired",
                "1:11": "published",
                "1:12": "retired",
            },
        )
        MODULE.validate_final_inspection(aggregate)

    def test_multiserver_client_environment_aligns_addresses_and_pools(self):
        args = MODULE.argparse.Namespace(
            server_port=4100,
            server_count=2,
            client_read_cache="on",
            read_cache_entries=4096,
        )
        paths = MODULE.argparse.Namespace(intercept=Path("/tmp/liblegofs_intercept.so"))
        environment = MODULE.client_environment(
            args,
            paths,
            base_path=Path("/tmp/legofs"),
            pools=[Path("/tmp/pool-0"), Path("/tmp/pool-1")],
            posix_trace_dir=None,
        )
        self.assertEqual(environment["LEGOFS_SERVERS"], "127.0.0.1:4100,127.0.0.1:4101")
        self.assertEqual(environment["LEGOFS_LIFECYCLE_DEVICES"], "/tmp/pool-0,/tmp/pool-1")
        self.assertEqual(environment["LEGOFS_LIFECYCLE_READ_CACHE_ENTRIES"], "4096")
        self.assertNotIn("LEGOFS_LIFECYCLE_DEVICE", environment)

    def test_measured_arena_and_cache_defaults(self):
        self.assertEqual(MODULE.DEFAULT_WRITE_ARENA_SLOTS, 64)
        self.assertEqual(MODULE.DEFAULT_READ_CACHE_ENTRIES, 2048)
        self.assertEqual(MODULE.DEFAULT_RUNNER_WATCHDOG_SECONDS, 12 * 60 * 60)

    def test_inspection_rejects_legacy_data_activity(self):
        record = inspection_record(fresh=False)
        record["fabric"]["legacy_write_file_block_ops"] = 1
        with self.assertRaises(MODULE.RunnerError):
            MODULE.validate_final_inspection(record)

    def test_direct_inspection_rejects_blob_payload_reads(self):
        record = inspection_record(fresh=False)
        record["fabric"]["blob_read_ops"] = 1
        record["fabric"]["blob_read_bytes"] = 4096
        with self.assertRaisesRegex(MODULE.RunnerError, "read payload"):
            MODULE.validate_final_inspection(record)

    def test_posix_summary_aggregates_rank_activity(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            for rank in range(2):
                for process in range(2):
                    record = {
                        "schema_version": "legofs.posix.path-summary.v2",
                        "pid": 100 + rank * 2 + process,
                        "tid": 1000 + rank * 2 + process,
                        "owner": 200 + rank * 2 + process,
                        "mpi_rank": rank,
                        "intercept_enabled": True,
                        "stats": posix_stats(1 if process == 0 else 0),
                        "syscall_classification": syscall_classification(
                            1 if process == 0 else 0
                        ),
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

    def test_posix_summary_supports_ten_ranks(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            for rank in range(10):
                record = {
                    "schema_version": "legofs.posix.path-summary.v2",
                    "pid": 100 + rank,
                    "tid": 1000 + rank,
                    "owner": 200 + rank,
                    "mpi_rank": rank,
                    "intercept_enabled": True,
                    "stats": posix_stats(),
                    "syscall_classification": syscall_classification(),
                }
                (directory / f"posix-path-{rank}.json").write_text(
                    json.dumps(record), encoding="utf-8"
                )
            summary = MODULE.parse_posix_summaries(directory, 10)
            self.assertEqual(summary["mpi_ranks"], list(range(10)))
            self.assertEqual(len(summary["rank_aggregates"]), 10)
            self.assertEqual(summary["aggregate"]["write_ops"], 10)

    def test_current_posix_schema_preserves_writer_and_direct_ro_evidence(self):
        record = cxl_posix_record(0)
        record["stats"].update({key: 0 for key in MODULE.CURRENT_POSIX_ADDITIONAL_COUNTERS})
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            path = directory / "posix-path-0.json"
            path.write_text(json.dumps(record))
            summary = MODULE.parse_posix_summaries(directory, 1)
            self.assertIn("writer_host_persist_jobs_completed", summary["aggregate"])
            del record["stats"]["writer_host_persist_jobs_failed"]
            path.write_text(json.dumps(record))
            with self.assertRaisesRegex(MODULE.RunnerError, "missing=.*writer_host_persist_jobs_failed"):
                MODULE.parse_posix_summaries(directory, 1)

    def test_retained_mapping_counter_extension_is_complete_and_strict(self):
        record = cxl_posix_record(0)
        record["stats"].update({key: 0 for key in MODULE.CURRENT_POSIX_ADDITIONAL_COUNTERS})
        record["stats"].update(direct_write_region_mmap_calls=1, direct_write_region_view_calls=99)
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            path = directory / "posix-path-0.json"
            path.write_text(json.dumps(record))
            summary = MODULE.parse_posix_summaries(directory, 1)
            self.assertEqual(summary["aggregate"]["direct_write_region_mmap_calls"], 1)
            self.assertEqual(summary["aggregate"]["direct_write_region_view_calls"], 99)
            del record["stats"]["direct_write_region_mmap_calls"]
            path.write_text(json.dumps(record))
            with self.assertRaisesRegex(MODULE.RunnerError, "missing=.*direct_write_region_mmap_calls"):
                MODULE.parse_posix_summaries(directory, 1)
            record["stats"]["direct_write_region_mmap_calls"] = 1
            record["stats"]["unknown_mapping_counter"] = 1
            path.write_text(json.dumps(record))
            with self.assertRaisesRegex(MODULE.RunnerError, "extra=.*unknown_mapping_counter"):
                MODULE.parse_posix_summaries(directory, 1)

    def test_native_writer_requires_every_job_and_receipt_complete(self):
        values = {
            "writer_host_persist_jobs_queued": 7,
            "writer_host_persist_jobs_completed": 7,
            "writer_host_persist_jobs_failed": 0,
            "writer_host_receipt_items_submitted": 7,
            "writer_host_msync_persist_jobs": 7,
            "writer_host_zicbom_persist_jobs": 0,
        }
        self.assertTrue(MODULE.validate_native_writer_persistence(
            {"records": [{"stats": values}]} )["accepted"])
        for key in values:
            with self.subTest(key=key), self.assertRaises(MODULE.RunnerError):
                MODULE.validate_native_writer_persistence(
                    {"records": [{"stats": {**values, key: values[key] + 1}}]})

    def test_cache_accounts_for_batched_snapshots_and_direct_ro_epochs(self):
        aggregate = posix_stats(0)
        aggregate.update({
            "direct_read_cache_hits": 100, "direct_read_cache_misses": 15,
            "direct_read_descriptor_loads": 115, "direct_read_data_maps": 15,
            "direct_read_acquire_rpcs": 4, "direct_read_release_rpcs": 5,
            "direct_read_release_leases": 10, "direct_read_snapshot_acquire_rpcs": 6,
            "direct_read_snapshot_entries": 6, "direct_read_snapshot_release_rpcs": 1,
            "direct_ro_layout_entries_loaded": 5,
            "direct_ro_epoch_acquires": 2, "direct_ro_epoch_releases": 2,
        })
        summary = {"aggregate": aggregate, "records": [{"cxl_serving_evidence": [
            {"batched_close_commands": 1, "batched_close_items": 6}]}]}
        evidence = MODULE.validate_coherent_read_cache(summary)
        self.assertEqual(evidence["snapshot_releases"], 6)
        for key in ("direct_ro_epoch_releases", "direct_read_snapshot_acquire_rpcs", "direct_read_data_maps"):
            with self.subTest(key=key), self.assertRaises(MODULE.RunnerError):
                MODULE.validate_coherent_read_cache({**summary, "aggregate": {**aggregate, key: aggregate[key] + 1}})

    def test_coherent_read_cache_requires_balanced_lifecycle_and_rpc_reduction(self):
        aggregate = posix_stats(0)
        aggregate.update(
            {
                "direct_read_cache_hits": 99,
                "direct_read_cache_misses": 1,
                "direct_read_descriptor_loads": 100,
                "direct_read_data_maps": 1,
                "direct_read_acquire_rpcs": 1,
                "direct_read_release_rpcs": 1,
                "direct_read_release_leases": 1,
            }
        )
        evidence = MODULE.validate_coherent_read_cache({"aggregate": aggregate})
        self.assertTrue(evidence["enabled"])
        self.assertEqual(evidence["hit_ratio"], 0.99)
        self.assertEqual(evidence["rpc_elimination_ratio"], 0.99)
        aggregate["direct_read_release_rpcs"] = 0
        with self.assertRaises(MODULE.RunnerError):
            MODULE.validate_coherent_read_cache({"aggregate": aggregate})

    def test_coherent_read_cache_requires_balanced_snapshot_release_rpcs(self):
        aggregate = posix_stats(0)
        aggregate.update(
            {
                "direct_read_cache_hits": 100,
                "direct_read_cache_misses": 100,
                "direct_read_descriptor_loads": 200,
                "direct_read_data_maps": 100,
                "direct_read_acquire_rpcs": 0,
                "direct_read_release_rpcs": 100,
                "direct_read_release_leases": 100,
                "direct_read_snapshot_acquire_rpcs": 100,
                "direct_read_snapshot_entries": 100,
                "direct_read_snapshot_release_rpcs": 100,
            }
        )
        evidence = MODULE.validate_coherent_read_cache({"aggregate": aggregate})
        self.assertEqual(evidence["snapshot_release_rpcs"], 100)
        self.assertEqual(evidence["release_batch_ratio"], 1)

    def test_lifecycle_rpc_costs_report_exact_ops_wait_and_rank_totals(self):
        aggregate = posix_stats(0)
        aggregate.update(
            {
                "lifecycle_metadata_lookup_rpcs": 2,
                "lifecycle_metadata_lookup_ns": 200_000,
                "lifecycle_blob_write_rpcs": 1,
                "lifecycle_blob_write_ns": 300_000,
                "direct_read_acquire_rpcs": 1,
                "direct_read_acquire_ns": 100_000,
            }
        )
        rank_zero = posix_stats(0)
        rank_zero.update(
            {
                "lifecycle_metadata_lookup_rpcs": 2,
                "lifecycle_metadata_lookup_ns": 200_000,
            }
        )
        rank_one = posix_stats(0)
        rank_one.update(
            {
                "lifecycle_blob_write_rpcs": 1,
                "lifecycle_blob_write_ns": 300_000,
                "direct_read_acquire_rpcs": 1,
                "direct_read_acquire_ns": 100_000,
            }
        )
        evidence = MODULE.analyze_lifecycle_rpc_costs(
            {
                "aggregate": aggregate,
                "rank_aggregates": [
                    {"mpi_rank": 0, "stats": rank_zero},
                    {"mpi_rank": 1, "stats": rank_one},
                ],
            }
        )
        self.assertEqual(evidence["aggregate"]["ops"], 4)
        self.assertEqual(evidence["aggregate"]["wait_ns"], 600_000)
        self.assertEqual(evidence["aggregate"]["rows"][0]["name"], "blob_write")
        self.assertEqual(evidence["ranks"][0]["ops"], 2)
        self.assertEqual(evidence["ranks"][1]["ops"], 2)

        aggregate["lifecycle_file_info_ns"] = 1
        with self.assertRaises(MODULE.RunnerError):
            MODULE.summarize_lifecycle_rpc_costs(aggregate)

    def test_uncached_direct_read_requires_zero_cache_work_and_balanced_rpc(self):
        aggregate = posix_stats(0)
        aggregate.update(
            {
                "direct_read_data_maps": 100,
                "direct_read_acquire_rpcs": 100,
                "direct_read_release_rpcs": 100,
                "direct_read_release_leases": 100,
            }
        )
        evidence = MODULE.validate_uncached_direct_read({"aggregate": aggregate})
        self.assertFalse(evidence["enabled"])
        self.assertEqual(evidence["rpc_elimination_ratio"], 0.0)

        aggregate["direct_read_cache_hits"] = 1
        with self.assertRaises(MODULE.RunnerError):
            MODULE.validate_uncached_direct_read({"aggregate": aggregate})

            for path in directory.glob("*.json"):
                record = json.loads(path.read_text(encoding="utf-8"))
                record["stats"] = posix_stats(1)
                record["syscall_classification"] = syscall_classification(1)
                path.write_text(json.dumps(record), encoding="utf-8")
            escaped = directory / "posix-path-0-0.json"
            record = json.loads(escaped.read_text(encoding="utf-8"))
            record["syscall_classification"] = syscall_classification(1, forbidden=1)
            escaped.write_text(json.dumps(record), encoding="utf-8")
            with self.assertRaisesRegex(MODULE.RunnerError, "escaped to host kernel"):
                MODULE.parse_posix_summaries(directory)

    def test_extended_posix_coverage_requires_find_and_all_observed_interfaces(self):
        required = (
            "read",
            "write",
            "close",
            "fstat",
            "lseek",
            "access",
            "fsync",
            "mkdir",
            "rmdir",
            "unlink",
            "statfs",
            "sync",
            "getdents64",
            "openat",
            "newfstatat",
        )
        summary = {
            "aggregate": {"realpath_ops": 6},
            "syscalls": [
                {"number": number, "name": name, "handled": 1}
                for number, name in enumerate(required)
            ],
        }
        self.assertEqual(
            MODULE.validate_extended_posix_coverage(summary),
            {name: 1 for name in required},
        )
        summary["aggregate"]["realpath_ops"] = 5
        with self.assertRaisesRegex(MODULE.RunnerError, "realpath"):
            MODULE.validate_extended_posix_coverage(summary)

    def test_native_cxl_system_sync_bridge_is_exact_and_child_scoped(self):
        summary = {
            "syscalls": [{"name": "sync", "handled": 4}],
        }
        text = "\n".join(
            [MODULE.SYSTEM_SYNC_BRIDGED_TOKEN] * 4
            + [MODULE.INTERCEPT_EXECUTABLE_SKIPPED_TOKEN] * 8
        )
        evidence = MODULE.validate_system_sync_bridge(text, summary, 2)
        self.assertEqual(evidence["handled_cxl_syncs"], 4)
        self.assertEqual(evidence["scoped_child_initializations"], 8)
        with self.assertRaises(MODULE.RunnerError):
            MODULE.validate_system_sync_bridge(
                text.replace(MODULE.SYSTEM_SYNC_BRIDGED_TOKEN, "", 1), summary, 2
            )
        with self.assertRaises(MODULE.RunnerError):
            MODULE.validate_system_sync_bridge(
                text.replace(MODULE.INTERCEPT_EXECUTABLE_SKIPPED_TOKEN, "", 1),
                summary,
                2,
            )

    def test_bounded_workload_summary_requires_path_and_validity_axes(self):
        with tempfile.TemporaryDirectory() as temporary:
            result_path = Path(temporary) / "result.txt"
            sections = "\n".join(f"[{name}]\nscore = 1" for name in MODULE.EXPECTED_TASKS)
            result_path.write_text(
                f"[run]\nprocs = 2\n{sections}\n[SCORE]\nSCORE = 1.0 [INVALID]\n",
                encoding="utf-8",
            )
            result = MODULE.parse_io500_result(result_path)
            self.assertEqual(result["mpi_ranks"], 2)
            with self.assertRaisesRegex(MODULE.RunnerError, "exactly 1 MPI ranks"):
                MODULE.parse_io500_result(result_path, 1)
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

    def test_find_valid_profile_requires_positive_non_invalid_matches(self):
        result = {
            "find": {
                name: {"found": 1, "invalid": False} for name in MODULE.FIND_TASKS
            }
        }
        MODULE.validate_find_coverage(result, "find-valid")
        MODULE.validate_find_coverage(result, "capacity-safe-extended-20s")
        result["find"]["find-hard"]["found"] = 0
        with self.assertRaisesRegex(MODULE.RunnerError, "find-hard"):
            MODULE.validate_find_coverage(result, "capacity-safe-extended-20s")

    def test_diagnostic_find_rejects_access_errors_and_missing_ranks(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            header = "runtime: 0.03 rate: 0.0\nrank, errors, unknown, found, total, checked\n"
            for task in MODULE.FIND_TASKS:
                (directory / f"{task}.csv").write_text(header + "0, 0, 0, 0, 2, 2\n1, 0, 0, 0, 0, 0\n")
            self.assertEqual(MODULE.validate_find_accesses(directory, 2)["find-easy"]["errors"], 0)
            path = directory / "find-easy.csv"
            path.write_text(header + "0, 1, 0, 0, 0, 2\n1, 0, 0, 0, 0, 0\n")
            with self.assertRaisesRegex(MODULE.RunnerError, "find-easy.*access counts"):
                MODULE.validate_find_accesses(directory, 2)
            path.write_text(header + "0, 0, 0, 0, 0, 2\n")
            with self.assertRaisesRegex(MODULE.RunnerError, "missing or duplicate MPI rank"):
                MODULE.validate_find_accesses(directory, 2)

    def test_pool_header_requires_exact_geometry(self):
        header = bytearray(128)
        struct.pack_into("<II", header, 0, 0xBADF5C01, MODULE.POOL_LAYOUT_VERSION)
        struct.pack_into("<II", header, 16, MODULE.EXTENT_PAGE_BYTES, MODULE.EXTENT_DESCRIPTOR_BYTES)
        struct.pack_into("<Q", header, 24, MODULE.POOL_DESCRIPTOR_COUNT)
        struct.pack_into("<Q", header, 32, MODULE.POOL_HEADER_BYTES)
        struct.pack_into("<Q", header, 40, MODULE.POOL_DATA_BYTES)
        struct.pack_into("<Q", header, 48, 7)
        struct.pack_into("<Q", header, 56, 256)
        struct.pack_into("<Q", header, 64, 1)
        struct.pack_into("<Q", header, 104, MODULE.POOL_PUBLICATION_DESCRIPTOR_OFFSET)
        struct.pack_into("<Q", header, 112, MODULE.PUBLICATION_DESCRIPTOR_BYTES)
        struct.pack_into("<Q", header, 120, MODULE.POOL_DESCRIPTOR_COUNT)
        record = MODULE.decode_pool_header(bytes(header), MODULE.POOL_BYTES)
        self.assertEqual(record["live_extents"], 1)
        self.assertEqual(record["allocated_pages"], 256)
        with self.assertRaises(MODULE.RunnerError):
            MODULE.decode_pool_header(bytes(header), MODULE.POOL_BYTES - 1)

    def test_packed_pool_header_requires_exact_durable_geometry(self):
        geometry = MODULE.make_packed_pool_geometry(64 * MODULE.MIB, 1024, 4)
        header = bytearray(184)
        struct.pack_into(
            "<II", header, 0, 0xBADF5C01, MODULE.PACKED_POOL_LAYOUT_VERSION
        )
        struct.pack_into(
            "<II",
            header,
            16,
            MODULE.EXTENT_PAGE_BYTES,
            MODULE.EXTENT_DESCRIPTOR_BYTES,
        )
        struct.pack_into("<Q", header, 24, geometry.descriptor_count)
        struct.pack_into("<Q", header, 32, geometry.header_bytes)
        struct.pack_into("<Q", header, 40, geometry.data_bytes)
        struct.pack_into("<Q", header, 104, geometry.publication_descriptor_offset)
        struct.pack_into("<Q", header, 112, MODULE.PUBLICATION_DESCRIPTOR_BYTES)
        struct.pack_into("<Q", header, 120, geometry.publication_descriptor_count)
        for offset, value in (
            (128, geometry.small_segment_count),
            (136, geometry.small_segment_bytes),
            (144, geometry.small_cell_count),
            (152, geometry.small_area_offset),
            (160, geometry.small_area_bytes),
            (168, geometry.general_data_offset),
            (176, geometry.format_checksum),
        ):
            struct.pack_into("<Q", header, offset, value)
        record = MODULE.decode_pool_header(bytes(header), geometry.file_bytes, geometry)
        self.assertEqual(record["small_cell_count"], geometry.small_cell_count)
        struct.pack_into("<Q", header, 176, geometry.format_checksum ^ 1)
        with self.assertRaises(MODULE.RunnerError):
            MODULE.decode_pool_header(bytes(header), geometry.file_bytes, geometry)

    def test_rank_environment_is_explicit_and_preloads_interceptor(self):
        values = MODULE.workload_rank_environment(
            {
                "LEGOFS_POSIX_DATA_PATH": "lifecycle",
                "INTERCEPT_ALL_OBJS": "1",
                "LD_LIBRARY_PATH": "/runtime/lib",
                "RUST_LOG": "warn",
                "UNRELATED_SECRET": "must-not-appear",
            },
            Path("/runtime/lib/liblegofs_intercept.so"),
            Path("/runtime/bin/io500"),
        )
        self.assertIn("LEGOFS_POSIX_DATA_PATH=lifecycle", values)
        self.assertIn("INTERCEPT_ALL_OBJS=1", values)
        self.assertIn("LD_PRELOAD=/runtime/lib/liblegofs_intercept.so", values)
        self.assertIn("LEGOFS_INTERCEPT_EXECUTABLE=/runtime/bin/io500", values)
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
            )
        self.assertEqual(environment["LEGOFS_ROOT_UID"], "1234")
        self.assertEqual(environment["LEGOFS_ROOT_GID"], "5678")
        self.assertEqual(environment["LEGOFS_ROOT_MODE"], "0755")

    def test_directory_smoke_preloads_interceptor_without_rank_summary(self):
        args = MODULE.argparse.Namespace(claim="native-riscv64-file-backed")
        paths = MODULE.argparse.Namespace(
            directory_smoke=Path("/runtime/posix_directory_smoke.py"),
            intercept=Path("/runtime/liblegofs_intercept.so"),
        )
        completed = {
            "rc": 0,
            "stdout": json.dumps(
                {
                    "schema_version": "legofs.posix.directory-smoke.v1",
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
                        "LEGOFS_POSIX_TRACE_DIR": "/runtime/rank-summaries",
                        "RUST_LOG": "warn",
                    },
                    Path("/runtime/namespace"),
                    output,
                )
        launched_environment = execute.call_args.kwargs["env"]
        self.assertNotIn("LEGOFS_POSIX_TRACE_DIR", launched_environment)
        self.assertEqual(
            launched_environment["LD_PRELOAD"], "/runtime/liblegofs_intercept.so"
        )
        self.assertEqual(
            launched_environment["LEGOFS_INTERCEPT_EXECUTABLE"],
            str(Path(sys.executable).resolve()),
        )
        self.assertTrue(record["record"]["cleaned"])

    def test_cxl_directory_smoke_does_not_preload_numactl(self):
        args = self.cxl_args()
        paths = self.runtime_paths()
        paths.directory_smoke = Path("/runtime/posix_directory_smoke.py")
        completed = {
            "rc": 0,
            "stdout": json.dumps(
                {
                    "schema_version": "legofs.posix.directory-smoke.v1",
                    "realpath": "/runtime/namespace/directory-smoke",
                    "entry": "payload.bin",
                    "size": 0,
                    "cleaned": True,
                }
            )
            + "\n",
            "stderr": "",
        }
        with tempfile.TemporaryDirectory() as temporary, mock.patch.object(
            MODULE, "command_result", return_value=completed
        ) as execute:
            MODULE.run_directory_smoke(
                args,
                paths,
                {"LEGOFS_POSIX_TRACE_DIR": "/runtime/rank-summaries"},
                Path("/runtime/namespace"),
                Path(temporary) / "directory-smoke.log",
            )
        command = execute.call_args.args[0]
        launched_environment = execute.call_args.kwargs["env"]
        env_index = command.index(str(paths.env))
        preload_index = command.index(
            "LD_PRELOAD=/opt/giga-native/lib/liblegofs_intercept.so"
        )
        scope_index = command.index(
            f"LEGOFS_INTERCEPT_EXECUTABLE={Path(sys.executable).resolve()}"
        )
        self.assertGreater(env_index, command.index("--"))
        self.assertGreater(preload_index, env_index)
        self.assertGreater(scope_index, env_index)
        self.assertNotIn("LD_PRELOAD", launched_environment)

    def test_owned_cleanup_rejects_wrong_token_and_removes_exact_root(self):
        with tempfile.TemporaryDirectory() as temporary:
            run_root = Path(temporary) / "owned-run"
            run_root.mkdir()
            marker = {
                "schema_version": MODULE.OWNERSHIP_SCHEMA,
                "token": "correct",
                "run_root": str(run_root),
            }
            MODULE.write_json(run_root / ".legofs-lifecycle-io500-owned.json", marker)
            with self.assertRaises(MODULE.RunnerError):
                MODULE.cleanup_owned_run(run_root, "wrong")
            self.assertTrue(run_root.is_dir())
            result = MODULE.cleanup_owned_run(run_root, "correct")
            self.assertTrue(result["absent"])

    def test_server_state_copy_accepts_snapshot_and_rejects_runaway_file(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            data_dir = root / "server"
            destination = root / "bundle"
            data_dir.mkdir()
            pool = data_dir / "cxl-region"
            pool.touch()
            snapshot = data_dir / "lifecycle-state.bin"
            snapshot.write_bytes(b"checkpoint")
            MODULE.copy_server_state(data_dir, destination, pool)
            self.assertEqual(
                (destination / snapshot.name).read_bytes(), b"checkpoint"
            )

            runaway = data_dir / "runaway.bin"
            with runaway.open("wb") as output:
                output.truncate(MODULE.MAX_SERVER_STATE_ARTIFACT_BYTES + 1)
            with self.assertRaisesRegex(MODULE.RunnerError, "unexpectedly large"):
                MODULE.copy_server_state(data_dir, root / "rejected", pool)

    def test_product_artifacts_use_semantic_names(self):
        root = SCRIPT.parents[1]
        paths = (
            SCRIPT,
            SCRIPT.with_suffix(".sh"),
            MODULE.CONFIG_SOURCE,
            MODULE.DIRECTORY_SMOKE_SOURCE,
            root / "legofs-bench/src/main.rs",
            root / "legofs-client/src/lib.rs",
            root / "legofs-intercept/src/lib.rs",
            root / "legofs-server/src/rpc.rs",
        )
        text = "\n".join(path.read_text(encoding="utf-8") for path in paths).lower()
        for letter in "abcde":
            for separator in (" ", "_", "-"):
                self.assertNotIn("phase" + separator + letter, text)


if __name__ == "__main__":
    unittest.main()
