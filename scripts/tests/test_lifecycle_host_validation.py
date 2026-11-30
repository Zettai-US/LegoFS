import argparse
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "run_lifecycle_host_validation.py"
SPEC = importlib.util.spec_from_file_location("run_lifecycle_host_validation", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


def checker_case_fixture(root: Path):
    cases = []
    for index, (name, mutation) in enumerate(sorted(MODULE.CASE_CONTRACT.items())):
        positive = f"histories/positive/{name}.edn"
        negative = f"histories/negative/{name}.edn"
        for relative, label in ((positive, "positive"), (negative, "negative")):
            path = root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f"{index}:{name}:{label}\n", encoding="utf-8")
        cases.append(
            {
                "name": name,
                "positive_history": positive,
                "negative_history": negative,
                "negative_mutation": mutation,
            }
        )
    return cases


def add_concurrency_fixture(summary, root: Path):
    def completion_events(
        op_id: int,
        owner: int,
        logical_range: str,
        extent_id: int,
        first_seq: int,
        layout_epoch: int,
    ):
        identity = {
            "op_id": op_id,
            "file_id": 101,
            "logical_range": logical_range,
            "extent_id": extent_id,
            "extent_generation": 1,
        }
        return [
            {
                "seq": first_seq,
                "event": "store_direct",
                "owner": owner,
                "layout_epoch": layout_epoch,
                "result": "pending",
                "error": "",
                **identity,
            },
            {
                "seq": first_seq + 1,
                "event": "persist",
                "owner": owner,
                "layout_epoch": layout_epoch,
                "result": "pending",
                "error": "",
                **identity,
            },
            {
                "seq": first_seq + 2,
                "event": "commit",
                "owner": owner,
                "layout_epoch": layout_epoch,
                "result": "pending",
                "error": "",
                **identity,
            },
            {
                "seq": first_seq + 3,
                "event": "publish",
                "owner": 0,
                "layout_epoch": layout_epoch + 1,
                "result": "success",
                "error": "",
                **identity,
            },
        ]

    disjoint_participants = [
        {"process": 0, "owner": 10001, "op_id": 1001},
        {"process": 1, "owner": 20002, "op_id": 1002},
    ]
    overlap_participants = [
        {"process": 0, "owner": 10001, "op_id": 1003},
        {"process": 1, "owner": 20002, "op_id": 1004},
    ]
    success = [
        {**entry, "status": "success", "error": ""}
        for entry in disjoint_participants
    ]
    overlap = [
        {**overlap_participants[0], "status": "pending", "error": ""},
        {
            **overlap_participants[1],
            "status": "conflict",
            "error": "range_conflict",
        },
    ]
    summary.update(
        {
            "concurrency_schema_version": "legofs.lifecycle.concurrency.v1",
            "concurrency_trace": "concurrency-trace.jsonl",
            "concurrency_witnesses": [
                {
                    "case": "disjoint-direct",
                    "scope": "tokio_client_rpc_future",
                    "rpc": "lifecycle_direct_write",
                    "participants": disjoint_participants,
                    "both_operations_fresh": True,
                    "both_pending_before_completion": True,
                    "outcomes": success,
                    "winner_process": None,
                    "loser_process": None,
                    "loser_error": None,
                },
                {
                    "case": "overlap-conflict",
                    "scope": "tokio_client_rpc_future",
                    "rpc": "lifecycle_reserve",
                    "participants": overlap_participants,
                    "both_operations_fresh": True,
                    "both_pending_before_completion": True,
                    "outcomes": overlap,
                    "winner_process": 0,
                    "loser_process": 1,
                    "loser_error": "range_conflict",
                },
            ],
        }
    )
    events = []
    sequence = 1
    for case, phase, participants, outcomes in [
        (
            "disjoint-direct",
            "begin_direct",
            disjoint_participants,
            [{**entry, "status": "pending", "error": ""} for entry in disjoint_participants],
        ),
        ("disjoint-direct", "finish_direct", disjoint_participants, success),
        ("overlap-conflict", "reserve", overlap_participants, overlap),
    ]:
        events.append(
            {
                "seq": sequence,
                "event": "pair_started",
                "case": case,
                "phase": phase,
                "scope": "tokio_client_rpc_future",
                "participants": participants,
            }
        )
        sequence += 1
        for participant in participants:
            events.append(
                {
                    "seq": sequence,
                    "event": "rpc_pending",
                    "case": case,
                    "phase": phase,
                    **participant,
                }
            )
            sequence += 1
        events.append(
            {
                "seq": sequence,
                "event": "pair_completed",
                "case": case,
                "phase": phase,
                "outcomes": outcomes,
            }
        )
        sequence += 1
    (root / "concurrency-trace.jsonl").write_text(
        "".join(json.dumps(event) + "\n" for event in events), encoding="utf-8"
    )
    lifecycle_events = [
        {
            "seq": 1,
            "event": "reserve",
            "op_id": 1001,
            "owner": 10001,
            "file_id": 101,
            "logical_range": "0:4",
            "layout_epoch": 1,
            "extent_id": 11,
            "extent_generation": 1,
            "result": "pending",
            "error": "",
            "active_candidate_op_ids": [1001],
        },
        {
            "seq": 2,
            "event": "reserve",
            "op_id": 1002,
            "owner": 20002,
            "file_id": 101,
            "logical_range": "4:4",
            "layout_epoch": 1,
            "extent_id": 12,
            "extent_generation": 1,
            "result": "pending",
            "error": "",
            "active_candidate_op_ids": [1001, 1002],
        },
        *completion_events(1001, 10001, "0:4", 11, 3, 1),
        *completion_events(1002, 20002, "4:4", 12, 7, 2),
        {
            "seq": 11,
            "event": "reserve",
            "op_id": 1003,
            "owner": 10001,
            "file_id": 102,
            "logical_range": "0:4",
            "layout_epoch": 3,
            "result": "pending",
            "error": "",
            "active_candidate_op_ids": [1003],
        },
        {
            "seq": 12,
            "event": "reserve_rejected",
            "op_id": 1004,
            "owner": 20002,
            "file_id": 102,
            "logical_range": "0:4",
            "layout_epoch": 3,
            "result": "conflict",
            "error": "range_conflict",
            "active_candidate_op_ids": [],
        },
    ]
    (root / "trace.jsonl").write_text(
        "".join(json.dumps(event) + "\n" for event in lifecycle_events),
        encoding="utf-8",
    )


def accepted_summary():
    return {
        "schema_version": "legofs.lifecycle.multiclient-history.v1",
        "verdict": "accepted",
        "owners": {"0": 10001, "1": 20002},
        "pool_size": 32 * 1024 * 1024,
        "max_extents": 24,
        "cases": [{"name": name} for name in sorted(MODULE.EXPECTED_CASES)],
        "direct_owners": [10001, 20002],
        "direct_grants": 16,
        "direct_stores": 16,
        "final_audit": {
            "pending_operations": 0,
            "reusable_extents": 0,
            "backend_live_extents": 16,
        },
    }


class LifecycleHostValidationTests(unittest.TestCase):
    def test_summary_accepts_frozen_two_owner_contract(self):
        MODULE.validate_generator_summary(accepted_summary())

    def test_summary_rejects_reuse_or_missing_case(self):
        reused = accepted_summary()
        reused["final_audit"]["reusable_extents"] = 1
        with self.assertRaises(MODULE.ValidationError):
            MODULE.validate_generator_summary(reused)
        missing = accepted_summary()
        missing["cases"].pop()
        with self.assertRaises(MODULE.ValidationError):
            MODULE.validate_generator_summary(missing)

    def test_checker_cases_bind_seven_independent_history_pairs(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            cases = checker_case_fixture(root)
            MODULE.validate_case_contract(cases, root)
            (root / cases[1]["negative_history"]).write_bytes(
                (root / cases[0]["negative_history"]).read_bytes()
            )
            with self.assertRaisesRegex(
                MODULE.ValidationError, "independent pairs"
            ):
                MODULE.validate_case_contract(cases, root)

    def test_checker_cases_reject_path_or_mutation_drift(self):
        for field, value in (
            ("negative_history", "histories/negative/other.edn"),
            ("negative_mutation", "different_semantics"),
        ):
            with self.subTest(field=field), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                cases = checker_case_fixture(root)
                cases[0][field] = value
                with self.assertRaisesRegex(
                    MODULE.ValidationError, "case contract"
                ):
                    MODULE.validate_case_contract(cases, root)

    def test_concurrency_evidence_requires_pending_pair_order_and_outcomes(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = accepted_summary()
            add_concurrency_fixture(summary, root)
            MODULE.validate_concurrency_witnesses(summary, root)
            events = [
                json.loads(line)
                for line in (root / "concurrency-trace.jsonl").read_text(
                    encoding="utf-8"
                ).splitlines()
            ]
            events.pop(1)
            (root / "concurrency-trace.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in events),
                encoding="utf-8",
            )
            with self.assertRaises(MODULE.ValidationError):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_evidence_rejects_serialized_lifecycle_state(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = accepted_summary()
            add_concurrency_fixture(summary, root)
            lifecycle_events = [
                json.loads(line)
                for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            lifecycle_events[1]["active_candidate_op_ids"] = [1002]
            (root / "trace.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in lifecycle_events),
                encoding="utf-8",
            )
            with self.assertRaises(MODULE.ValidationError):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_evidence_rejects_replayed_overlap_reserve(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = accepted_summary()
            add_concurrency_fixture(summary, root)
            lifecycle_events = [
                json.loads(line)
                for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            loser = next(event for event in lifecycle_events if event.get("op_id") == 1004)
            loser.update(
                {
                    "event": "retry_status",
                    "result": "conflict",
                    "error": "range_conflict",
                }
            )
            (root / "trace.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in lifecycle_events),
                encoding="utf-8",
            )
            with self.assertRaises(MODULE.ValidationError):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_evidence_rejects_disjoint_retry_status(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = accepted_summary()
            add_concurrency_fixture(summary, root)
            lifecycle_events = [
                json.loads(line)
                for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            lifecycle_events.append(
                {
                    "event": "retry_status",
                    "op_id": 1001,
                    "owner": 10001,
                    "result": "pending",
                    "error": "",
                    "active_candidate_op_ids": [],
                }
            )
            (root / "trace.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in lifecycle_events),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(MODULE.ValidationError, "retry/replay"):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_evidence_binds_each_disjoint_completion_chain(self):
        for mutation in ("missing-publish", "rebound-publish"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                summary = accepted_summary()
                add_concurrency_fixture(summary, root)
                lifecycle_events = [
                    json.loads(line)
                    for line in (root / "trace.jsonl")
                    .read_text(encoding="utf-8")
                    .splitlines()
                ]
                publish = next(
                    event
                    for event in lifecycle_events
                    if event.get("event") == "publish"
                    and event.get("op_id") == 1002
                )
                if mutation == "missing-publish":
                    lifecycle_events.remove(publish)
                else:
                    publish["op_id"] = 1001
                (root / "trace.jsonl").write_text(
                    "".join(json.dumps(event) + "\n" for event in lifecycle_events),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(
                    MODULE.ValidationError, "completion chain"
                ):
                    MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_evidence_rejects_loser_lifecycle_owner_drift(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = accepted_summary()
            add_concurrency_fixture(summary, root)
            lifecycle_events = [
                json.loads(line)
                for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            loser = next(
                event
                for event in lifecycle_events
                if event.get("event") == "reserve_rejected"
            )
            loser["owner"] = 0
            (root / "trace.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in lifecycle_events),
                encoding="utf-8",
            )
            with self.assertRaises(MODULE.ValidationError):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_evidence_rejects_summary_outcome_identity_drift(self):
        for field, value in (("owner", 99_999), ("op_id", 99_999)):
            with self.subTest(field=field), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                summary = accepted_summary()
                add_concurrency_fixture(summary, root)
                summary["concurrency_witnesses"][0]["outcomes"][0][field] = value
                with self.assertRaises(MODULE.ValidationError):
                    MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_evidence_rejects_op_id_reuse_across_cases(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = accepted_summary()
            add_concurrency_fixture(summary, root)
            disjoint = next(
                witness
                for witness in summary["concurrency_witnesses"]
                if witness["case"] == "disjoint-direct"
            )
            overlap = next(
                witness
                for witness in summary["concurrency_witnesses"]
                if witness["case"] == "overlap-conflict"
            )
            reused_op_id = disjoint["participants"][0]["op_id"]
            for entry in overlap["participants"] + overlap["outcomes"]:
                if entry["process"] == 0:
                    entry["op_id"] = reused_op_id
            with self.assertRaisesRegex(
                MODULE.ValidationError, "not globally fresh"
            ):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_evidence_rejects_boolean_identity_aliases(self):
        for target in ("participant", "roles", "trace-sequence", "trace-process"):
            with self.subTest(target=target), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                summary = accepted_summary()
                add_concurrency_fixture(summary, root)
                if target == "participant":
                    for witness in summary["concurrency_witnesses"]:
                        for entry in witness["participants"] + witness["outcomes"]:
                            entry["process"] = bool(entry["process"])
                elif target == "roles":
                    overlap = next(
                        witness
                        for witness in summary["concurrency_witnesses"]
                        if witness["case"] == "overlap-conflict"
                    )
                    overlap["winner_process"] = bool(overlap["winner_process"])
                    overlap["loser_process"] = bool(overlap["loser_process"])
                else:
                    events = [
                        json.loads(line)
                        for line in (root / "concurrency-trace.jsonl")
                        .read_text(encoding="utf-8")
                        .splitlines()
                    ]
                    if target == "trace-sequence":
                        events[0]["seq"] = True
                    else:
                        group = [
                            event
                            for event in events
                            if event.get("case") == "disjoint-direct"
                            and event.get("phase") == "begin_direct"
                        ]
                        for event in group:
                            for entry in event.get("participants", []):
                                if entry.get("process") == 0:
                                    entry["process"] = False
                            for entry in event.get("outcomes", []):
                                if entry.get("process") == 0:
                                    entry["process"] = False
                            if event.get("process") == 0:
                                event["process"] = False
                    (root / "concurrency-trace.jsonl").write_text(
                        "".join(json.dumps(event) + "\n" for event in events),
                        encoding="utf-8",
                    )
                with self.assertRaises(MODULE.ValidationError):
                    MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_evidence_rejects_mismatched_overlap_range(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = accepted_summary()
            add_concurrency_fixture(summary, root)
            lifecycle = [
                json.loads(line)
                for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            loser = next(event for event in lifecycle if event.get("op_id") == 1004)
            loser["file_id"] = 999
            loser["logical_range"] = "64:4"
            (root / "trace.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in lifecycle),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(
                MODULE.ValidationError, "overlap lifecycle range"
            ):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_evidence_rejects_duplicate_trace_members(self):
        for event_name, field in (
            ("pair_started", "participants"),
            ("pair_completed", "outcomes"),
        ):
            with self.subTest(event=event_name), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                summary = accepted_summary()
                add_concurrency_fixture(summary, root)
                events = [
                    json.loads(line)
                    for line in (root / "concurrency-trace.jsonl")
                    .read_text(encoding="utf-8")
                    .splitlines()
                ]
                target = next(
                    event
                    for event in events
                    if event.get("case") == "disjoint-direct"
                    and event.get("phase") == "begin_direct"
                    and event.get("event") == event_name
                )
                target[field].append(dict(target[field][0]))
                (root / "concurrency-trace.jsonl").write_text(
                    "".join(json.dumps(event) + "\n" for event in events),
                    encoding="utf-8",
                )
                with self.assertRaises(MODULE.ValidationError):
                    MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_evidence_rejects_process_owner_swap(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = accepted_summary()
            add_concurrency_fixture(summary, root)
            swap = {10001: 20002, 20002: 10001}
            for witness in summary["concurrency_witnesses"]:
                for entry in witness["participants"] + witness["outcomes"]:
                    entry["owner"] = swap[entry["owner"]]
            events = [
                json.loads(line)
                for line in (root / "concurrency-trace.jsonl")
                .read_text(encoding="utf-8")
                .splitlines()
            ]
            for event in events:
                for entry in event.get("participants", []):
                    entry["owner"] = swap[entry["owner"]]
                for entry in event.get("outcomes", []):
                    entry["owner"] = swap[entry["owner"]]
                if event.get("owner") in swap:
                    event["owner"] = swap[event["owner"]]
            (root / "concurrency-trace.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in events), encoding="utf-8"
            )
            lifecycle = [
                json.loads(line)
                for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            for event in lifecycle:
                if event.get("owner") in swap:
                    event["owner"] = swap[event["owner"]]
            (root / "trace.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in lifecycle), encoding="utf-8"
            )
            with self.assertRaises(MODULE.ValidationError):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_evidence_rejects_unrelated_forged_coexistence(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = accepted_summary()
            add_concurrency_fixture(summary, root)
            lifecycle = [
                json.loads(line)
                for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            next(event for event in lifecycle if event.get("op_id") == 1002)[
                "active_candidate_op_ids"
            ] = [1002]
            next(event for event in lifecycle if event.get("op_id") == 1003)[
                "active_candidate_op_ids"
            ] = [1001, 1002]
            (root / "trace.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in lifecycle), encoding="utf-8"
            )
            with self.assertRaises(MODULE.ValidationError):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_ras_delta_requires_no_new_lines_or_counter_change(self):
        before = {"kernel_lines": ["old"], "edac": {"ce": 4}}
        self.assertTrue(MODULE.ras_delta(before, before)["accepted"])
        after_line = {"kernel_lines": ["old", "new"], "edac": {"ce": 4}}
        self.assertFalse(MODULE.ras_delta(before, after_line)["accepted"])
        after_count = {"kernel_lines": ["old"], "edac": {"ce": 5}}
        self.assertFalse(MODULE.ras_delta(before, after_count)["accepted"])

    def test_generator_command_applies_explicit_numa_policy(self):
        command = MODULE.generator_command(Path("/bin/generator"), Path("/dev/shm/run"), 0, 4)
        self.assertEqual(
            command[:5],
            ["numactl", "--cpunodebind=0", "--membind=4", "--", "/bin/generator"],
        )
        self.assertEqual(command[-2:], ["--output-dir", "/dev/shm/run"])

    def test_non_numa_host_may_omit_memory_inventory(self):
        status = "Name:\tpython\nCpus_allowed_list:\t0-7\n"
        self.assertEqual(MODULE.optional_status_list(status, "Cpus_allowed_list"), set(range(8)))
        self.assertIsNone(MODULE.optional_status_list(status, "Mems_allowed_list"))

    def test_native_paths_must_be_fresh_strict_descendants(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            run, bundle, allowed = MODULE.validate_paths(
                "native-riscv64", root / "run", root / "bundle", root
            )
            self.assertEqual(run, (root / "run").resolve())
            self.assertEqual(bundle, (root / "bundle").resolve())
            self.assertEqual(allowed, root.resolve())
            with self.assertRaises(MODULE.ValidationError):
                MODULE.validate_paths("native-riscv64", root, root / "bundle", root)


if __name__ == "__main__":
    unittest.main()
