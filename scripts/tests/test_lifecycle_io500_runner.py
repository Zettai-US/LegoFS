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
        "non_badfs_forward": 0,
        "forbidden_badfs_forward": forbidden,
    }
    return {
        "totals": {
            key: row[key]
            for key in (
                "handled",
                "rejected",
                "non_badfs_forward",
                "forbidden_badfs_forward",
            )
        },
        "syscalls": [row] if handled or forbidden else [],
    }


class LifecycleIo500RunnerTests(unittest.TestCase):
    def test_config_has_fixed_semantics_tasks_and_geometry(self):
        record = MODULE.validate_config_source(MODULE.CONFIG_SOURCE)
        self.assertEqual(record["tasks"], list(MODULE.EXPECTED_TASKS))
        self.assertEqual(record["profile"], "quick")
        find_record = MODULE.validate_config_source(MODULE.FIND_VALID_CONFIG_SOURCE)
        self.assertEqual(find_record["profile"], "find-valid")
        self.assertEqual(find_record["stonewall_seconds"], 15)
        official = MODULE.validate_config_source(MODULE.OFFICIAL_CONFIG_SOURCE)
        self.assertEqual(official["profile"], "official-extended-300s")
        self.assertEqual(official["stonewall_seconds"], 300)
        self.assertEqual(MODULE.LIFECYCLE_MAX_EXTENTS, 524288)
        self.assertEqual(MODULE.POOL_DATA_BYTES, 2 * 1024 * 1024 * 1024)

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
        paths = MODULE.argparse.Namespace(intercept=Path("/tmp/libbadfs_intercept.so"))
        environment = MODULE.client_environment(
            args,
            paths,
            base_path=Path("/tmp/badfs"),
            pools=[Path("/tmp/pool-0"), Path("/tmp/pool-1")],
            posix_trace_dir=None,
        )
        self.assertEqual(environment["BADFS_SERVERS"], "127.0.0.1:4100,127.0.0.1:4101")
        self.assertEqual(environment["BADFS_LIFECYCLE_DEVICES"], "/tmp/pool-0,/tmp/pool-1")
        self.assertEqual(environment["BADFS_LIFECYCLE_READ_CACHE_ENTRIES"], "4096")
        self.assertNotIn("BADFS_LIFECYCLE_DEVICE", environment)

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
                        "schema_version": "badfs.posix.path-summary.v2",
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
                    "schema_version": "badfs.posix.path-summary.v2",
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
        result["find"]["find-hard"]["found"] = 0
        with self.assertRaisesRegex(MODULE.RunnerError, "find-hard"):
            MODULE.validate_find_coverage(result, "find-valid")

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
                "BADFS_POSIX_DATA_PATH": "lifecycle",
                "INTERCEPT_ALL_OBJS": "1",
                "LD_LIBRARY_PATH": "/runtime/lib",
                "RUST_LOG": "warn",
                "UNRELATED_SECRET": "must-not-appear",
            },
            Path("/runtime/lib/libbadfs_intercept.so"),
        )
        self.assertIn("BADFS_POSIX_DATA_PATH=lifecycle", values)
        self.assertIn("INTERCEPT_ALL_OBJS=1", values)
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
