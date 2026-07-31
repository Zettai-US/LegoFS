import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "run_lifecycle_multiclient_checker.py"
SPEC = importlib.util.spec_from_file_location("lifecycle_multiclient_runner", SCRIPT)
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


def _edn_scalar(value):
    if value is None:
        return "nil"
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, str) and value.startswith(":"):
        return value
    return json.dumps(value)


def _write_history(path: Path, operations):
    lines = ["["]
    for kind, process, mops in operations:
        encoded_mops = " ".join(
            f"[:{mop_kind} :{key} {_edn_scalar(value)}]"
            for mop_kind, key, value in mops
        )
        lines.append(
            f" {{:type :{kind}, :process {process}, :f :txn, :value [{encoded_mops}]}}"
        )
    lines.append("]")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def history_production_fixture(root: Path, *, direct_read: bool = True):
    cases = checker_case_fixture(root)
    summary = {
        "cases": cases,
        "owners": {"0": 10001, "1": 20002},
        "direct_read_mode": direct_read,
        "direct_read_trace": "direct-read-trace.jsonl" if direct_read else None,
        "concurrency_witnesses": [
            {
                "case": "overlap-conflict",
                "winner_process": 0,
                "loser_process": 1,
            }
        ],
    }
    approved = MODULE._approved_histories(summary)
    for case in cases:
        name = case["name"]
        positive = approved[name]
        _write_history(root / case["positive_history"], positive)
        _write_history(root / case["negative_history"], MODULE._negative_history(name, positive))

    lifecycle = []
    generations = {}
    extent_id = 1
    op_id = 1000
    sequence = 1
    for history in approved.values():
        for kind, process, mops in history:
            if kind != "ok":
                continue
            for mop_kind, key, value in mops:
                if (
                    mop_kind != "w"
                    or key not in MODULE.PAYLOAD_RANGES
                    or not isinstance(value, str)
                    or value.startswith(":")
                ):
                    continue
                file_id, start, length = MODULE.PAYLOAD_RANGES[key]
                checksum = MODULE._fnv1a(value)
                generation = 1
                owner = summary["owners"][str(process)]
                for stage_index, stage in enumerate(MODULE.WRITE_STAGE_NAMES):
                    lifecycle.append(
                        {
                            "seq": sequence,
                            "event": stage,
                            "op_id": op_id,
                            "file_id": file_id,
                            "logical_range": f"{start}:{length}",
                            "owner": 0 if stage == "publish" else owner,
                            "extent_id": extent_id,
                            "extent_generation": generation,
                            "layout_epoch": extent_id + (1 if stage == "publish" else 0),
                            "checksum": (
                                "0000000000000000"
                                if stage_index < 3
                                else f"{checksum:016x}"
                            ),
                            "result": "success" if stage == "publish" else "pending",
                            "error": "",
                        }
                    )
                    sequence += 1
                generations[(file_id, start, length, checksum)] = (
                    op_id,
                    extent_id,
                    generation,
                )
                op_id += 1
                extent_id += 1

    direct_events = []
    read_index = 0
    for history in approved.values():
        for kind, process, mops in history:
            if kind != "ok":
                continue
            for mop_kind, key, value in mops:
                if mop_kind != "r" or key not in MODULE.PAYLOAD_RANGES:
                    continue
                file_id, start, length = MODULE.PAYLOAD_RANGES[key]
                owner = summary["owners"][str(process)]
                if value == ":absent":
                    if direct_read:
                        direct_events.append(
                            {
                                "event": "acquire_absent",
                                "process": process,
                                "owner": owner,
                                "file_id": file_id,
                                "range_offset": start,
                                "range_length": length,
                                "path": "direct_read",
                            }
                        )
                    continue
                checksum = MODULE._fnv1a(value)
                write_op_id, extent, generation = generations[
                    (file_id, start, length, checksum)
                ]
                if not direct_read:
                    lifecycle.append(
                        {
                            "op_id": write_op_id,
                            "event": "read",
                            "file_id": file_id,
                            "logical_range": f"{start}:{length}",
                            "extent_id": extent,
                            "extent_generation": generation,
                            "layout_epoch": extent + 1,
                            "checksum": f"{checksum:016x}",
                        }
                    )
                    continue
                read_index += 1
                lease = read_index
                identity = {
                    "process": process,
                    "owner": owner,
                    "read_lease_id": lease,
                    "file_id": file_id,
                    "range_offset": start,
                    "range_length": length,
                    "extent_id": extent,
                    "extent_generation": generation,
                    "layout_epoch": extent + 1,
                    "checksum": checksum,
                    "path": "direct_read",
                    "purpose": "history_observation",
                }
                lifecycle.append(
                    {
                        "op_id": write_op_id,
                        "event": "grant_direct_read",
                        "request_owner": owner,
                        "read_lease_id": lease,
                        "file_id": file_id,
                        "logical_range": f"{start}:{length}",
                        "extent_id": extent,
                        "extent_generation": generation,
                        "layout_epoch": extent + 1,
                        "checksum": f"{checksum:016x}",
                    }
                )
                lifecycle.append(
                    {
                        "op_id": write_op_id,
                        "event": "release_direct_read",
                        "request_owner": owner,
                        "read_lease_id": lease,
                        "file_id": file_id,
                        "logical_range": f"{start}:{length}",
                        "extent_id": extent,
                        "extent_generation": generation,
                        "layout_epoch": extent + 1,
                        "checksum": f"{checksum:016x}",
                    }
                )
                for event_name in (
                    "acquire",
                    "validate",
                    "mmap",
                    "checksum",
                    "unmap",
                    "release",
                ):
                    event = {"event": event_name, **identity}
                    if event_name == "checksum":
                        event.update(
                            {"observed_checksum": checksum, "checksum_match": True}
                        )
                    if event_name == "release":
                        event["completed"] = True
                    direct_events.append(event)

    if direct_read:
        file_id, start, length = MODULE.PAYLOAD_RANGES["rename-r0"]
        direct_events.append(
            {
                "event": "acquire_absent",
                "process": 0,
                "owner": summary["owners"]["0"],
                "file_id": file_id,
                "range_offset": start,
                "range_length": length,
                "path": "direct_read",
            }
        )

    (root / "trace.jsonl").write_text(
        "".join(json.dumps(event) + "\n" for event in lifecycle), encoding="utf-8"
    )
    if direct_read:
        summary["direct_read_observations"] = read_index
        summary["direct_read_releases"] = read_index
        (root / "direct-read-trace.jsonl").write_text(
            "".join(json.dumps(event) + "\n" for event in direct_events),
            encoding="utf-8",
        )
    return summary


def concurrency_fixture(root: Path, *, overlap_winner: int = 0):
    def completion_events(
        op_id: int,
        owner: int,
        logical_range: str,
        extent_id: int,
        first_seq: int,
        layout_epoch: int,
        file_id: int = 101,
    ):
        identity = {
            "op_id": op_id,
            "file_id": file_id,
            "logical_range": logical_range,
            "extent_id": extent_id,
            "extent_generation": 1,
        }
        return [
            {
                "seq": first_seq,
                "event": "prepare",
                "owner": owner,
                "layout_epoch": layout_epoch,
                "result": "pending",
                "error": "",
                **identity,
            },
            {
                "seq": first_seq + 1,
                "event": "grant_direct",
                "owner": owner,
                "layout_epoch": layout_epoch,
                "result": "pending",
                "error": "",
                **identity,
            },
            {
                "seq": first_seq + 2,
                "event": "store_direct",
                "owner": owner,
                "layout_epoch": layout_epoch,
                "result": "pending",
                "error": "",
                **identity,
            },
            {
                "seq": first_seq + 3,
                "event": "persist",
                "owner": owner,
                "layout_epoch": layout_epoch,
                "result": "pending",
                "error": "",
                **identity,
            },
            {
                "seq": first_seq + 4,
                "event": "commit",
                "owner": owner,
                "layout_epoch": layout_epoch,
                "result": "pending",
                "error": "",
                **identity,
            },
            {
                "seq": first_seq + 5,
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
    overlap_loser = 1 - overlap_winner
    success = [
        {**entry, "status": "success", "error": ""}
        for entry in disjoint_participants
    ]
    overlap = [
        {
            **entry,
            "status": "pending" if entry["process"] == overlap_winner else "conflict",
            "error": "" if entry["process"] == overlap_winner else "range_conflict",
        }
        for entry in overlap_participants
    ]
    summary = {
        "concurrency_schema_version": "badfs.lifecycle.concurrency.v1",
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
                "winner_process": overlap_winner,
                "loser_process": overlap_loser,
                "loser_error": "range_conflict",
            },
        ],
    }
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
        *completion_events(1002, 20002, "4:4", 12, 9, 1),
        {
            "seq": 15,
            "event": "reserve",
            "op_id": overlap_participants[overlap_winner]["op_id"],
            "owner": overlap_participants[overlap_winner]["owner"],
            "file_id": 102,
            "logical_range": "0:4",
            "layout_epoch": 3,
            "extent_id": 13,
            "extent_generation": 1,
            "result": "pending",
            "error": "",
            "active_candidate_op_ids": [overlap_participants[overlap_winner]["op_id"]],
        },
        {
            "seq": 16,
            "event": "reserve_rejected",
            "op_id": overlap_participants[overlap_loser]["op_id"],
            "owner": overlap_participants[overlap_loser]["owner"],
            "file_id": 102,
            "logical_range": "0:4",
            "layout_epoch": 3,
            "result": "conflict",
            "error": "range_conflict",
            "active_candidate_op_ids": [],
        },
        *completion_events(
            overlap_participants[overlap_winner]["op_id"],
            overlap_participants[overlap_winner]["owner"],
            "0:4",
            13,
            17,
            3,
            102,
        ),
        {
            "seq": 23,
            "event": "grant_direct_read",
            "op_id": overlap_participants[overlap_winner]["op_id"],
            "owner": 0,
            "request_owner": overlap_participants[overlap_loser]["owner"],
            "read_lease_id": 1,
            "file_id": 102,
            "logical_range": "0:4",
            "layout_epoch": 4,
            "extent_id": 13,
            "extent_generation": 1,
            "checksum": "feedface00000001",
            "result": "success",
            "error": "read_only",
            "active_candidate_op_ids": [],
        },
    ]
    overlap_publish = next(
        event
        for event in lifecycle_events
        if event.get("event") == "publish"
        and event.get("op_id") == overlap_participants[overlap_winner]["op_id"]
    )
    overlap_publish["checksum"] = "feedface00000001"
    (root / "trace.jsonl").write_text(
        "".join(json.dumps(event) + "\n" for event in lifecycle_events),
        encoding="utf-8",
    )
    return summary


class LifecycleMulticlientRunnerTests(unittest.TestCase):
    def result(self, returncode: int, stdout: bytes) -> subprocess.CompletedProcess[bytes]:
        return subprocess.CompletedProcess(
            args=["checker"], returncode=returncode, stdout=stdout, stderr=b""
        )

    def test_positive_requires_real_valid_marker_and_zero_rc(self):
        MODULE.checker_verdict(self.result(0, b"valid?=true\n"), expected_valid=True)
        with self.assertRaises(RuntimeError):
            MODULE.checker_verdict(self.result(1, b"valid?=true\n"), expected_valid=True)
        with self.assertRaises(RuntimeError):
            MODULE.checker_verdict(self.result(0, b"status=ok\n"), expected_valid=True)

    def test_negative_requires_invalid_marker_and_nonzero_rc(self):
        MODULE.checker_verdict(self.result(1, b"valid?=false\n"), expected_valid=False)
        with self.assertRaises(RuntimeError):
            MODULE.checker_verdict(self.result(0, b"valid?=false\n"), expected_valid=False)
        with self.assertRaises(RuntimeError):
            MODULE.checker_verdict(self.result(1, b"checker crashed\n"), expected_valid=False)
        with self.assertRaises(RuntimeError):
            MODULE.checker_verdict(self.result(255, b"valid?=false\n"), expected_valid=False)

    def test_checker_cases_bind_seven_independent_history_pairs(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            cases = checker_case_fixture(root)
            MODULE.validate_case_contract(cases, root)
            (root / cases[1]["positive_history"]).write_bytes(
                (root / cases[0]["positive_history"]).read_bytes()
            )
            with self.assertRaisesRegex(RuntimeError, "independent pairs"):
                MODULE.validate_case_contract(cases, root)

    def test_checker_cases_reject_path_or_mutation_drift(self):
        for field, value in (
            ("positive_history", "histories/positive/other.edn"),
            ("negative_mutation", "different_semantics"),
        ):
            with self.subTest(field=field), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                cases = checker_case_fixture(root)
                cases[0][field] = value
                with self.assertRaisesRegex(RuntimeError, "case contract"):
                    MODULE.validate_case_contract(cases, root)

    def test_history_contract_binds_all_cases_to_direct_read_production(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = history_production_fixture(root)
            lifecycle = [
                json.loads(line)
                for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            for stage in MODULE.WRITE_STAGE_NAMES:
                self.assertEqual(
                    sum(event.get("event") == stage for event in lifecycle),
                    14,
                )
            MODULE.validate_case_contract(summary["cases"], root)
            MODULE.validate_history_production_contract(summary, root)

    def test_history_contract_rejects_fabricated_single_operation_history(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = history_production_fixture(root)
            case = next(case for case in summary["cases"] if case["name"] == "rename-stable-id")
            (root / case["positive_history"]).write_text(
                '[{:type :ok, :process 0, :f :txn, :value [[:w :rename-r0 "n000"]]}]\n',
                encoding="utf-8",
            )
            with self.assertRaisesRegex(RuntimeError, "semantic contract"):
                MODULE.validate_history_production_contract(summary, root)

    def test_history_contract_rejects_wrong_declared_negative_mutation(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = history_production_fixture(root)
            case = next(case for case in summary["cases"] if case["name"] == "lost-publish-reply")
            positive = root / case["positive_history"]
            (root / case["negative_history"]).write_bytes(positive.read_bytes())
            with self.assertRaisesRegex(RuntimeError, "semantic contract"):
                MODULE.validate_history_production_contract(summary, root)

    def test_history_contract_rejects_history_to_lifecycle_value_drift(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = history_production_fixture(root)
            events = [
                json.loads(line)
                for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            target = next(
                event
                for event in events
                if event.get("event") == "persist"
                and event.get("file_id") == 107
                and event.get("checksum") == f'{MODULE._fnv1a("l111"):016x}'
            )
            target["checksum"] = "0000000000000000"
            (root / "trace.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in events), encoding="utf-8"
            )
            with self.assertRaisesRegex(RuntimeError, "write is not uniquely bound"):
                MODULE.validate_history_production_contract(summary, root)

    def test_history_contract_rejects_direct_read_actor_drift(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = history_production_fixture(root)
            events = [
                json.loads(line)
                for line in (root / "direct-read-trace.jsonl")
                .read_text(encoding="utf-8")
                .splitlines()
            ]
            lease = next(
                event["read_lease_id"]
                for event in events
                if event.get("event") == "acquire" and event.get("file_id") == 107
            )
            for event in events:
                if event.get("read_lease_id") == lease:
                    event["process"] = 0
            (root / "direct-read-trace.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in events), encoding="utf-8"
            )
            with self.assertRaisesRegex(RuntimeError, "read is not bound"):
                MODULE.validate_history_production_contract(summary, root)

    def test_history_contract_rejects_incomplete_nonconcurrent_write_chain(self):
        for stage in ("prepare", "grant_direct", "publish"):
            with self.subTest(stage=stage), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                summary = history_production_fixture(root)
                events = [
                    json.loads(line)
                    for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
                ]
                target_persist = next(
                    event
                    for event in events
                    if event.get("event") == "persist"
                    and event.get("file_id") == 107
                    and event.get("checksum") == f'{MODULE._fnv1a("l111"):016x}'
                )
                events.remove(
                    next(
                        event
                        for event in events
                        if event.get("event") == stage
                        and event.get("op_id") == target_persist["op_id"]
                    )
                )
                (root / "trace.jsonl").write_text(
                    "".join(json.dumps(event) + "\n" for event in events),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(RuntimeError, "completion chain"):
                    MODULE.validate_history_production_contract(summary, root)

    def test_history_contract_rejects_publish_extent_rebound(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = history_production_fixture(root)
            events = [
                json.loads(line)
                for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            target = next(
                event
                for event in events
                if event.get("event") == "publish"
                and event.get("file_id") == 107
                and event.get("checksum") == f'{MODULE._fnv1a("l111"):016x}'
            )
            target["extent_id"] = 999
            (root / "trace.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in events), encoding="utf-8"
            )
            with self.assertRaisesRegex(RuntimeError, "completion chain"):
                MODULE.validate_history_production_contract(summary, root)

    def test_history_contract_rejects_write_layout_epoch_drift(self):
        for mutation in ("candidate", "publish"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                summary = history_production_fixture(root)
                events = [
                    json.loads(line)
                    for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
                ]
                target_persist = next(
                    event
                    for event in events
                    if event.get("event") == "persist"
                    and event.get("file_id") == 107
                    and event.get("checksum") == f'{MODULE._fnv1a("l111"):016x}'
                )
                target = next(
                    event
                    for event in events
                    if event.get("event")
                    == ("prepare" if mutation == "candidate" else "publish")
                    and event.get("op_id") == target_persist["op_id"]
                )
                target["layout_epoch"] = target_persist["layout_epoch"]
                if mutation == "candidate":
                    target["layout_epoch"] += 1
                (root / "trace.jsonl").write_text(
                    "".join(json.dumps(event) + "\n" for event in events),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(RuntimeError, "layout epoch"):
                    MODULE.validate_history_production_contract(summary, root)

    def test_history_contract_rejects_direct_read_layout_epoch_rebind(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = history_production_fixture(root)
            events = [
                json.loads(line)
                for line in (root / "direct-read-trace.jsonl")
                .read_text(encoding="utf-8")
                .splitlines()
            ]
            lease = next(
                event["read_lease_id"]
                for event in events
                if event.get("event") == "acquire" and event.get("file_id") == 107
            )
            for event in events:
                if event.get("read_lease_id") == lease:
                    event["layout_epoch"] -= 1
            (root / "direct-read-trace.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in events), encoding="utf-8"
            )
            with self.assertRaisesRegex(RuntimeError, "read is not bound"):
                MODULE.validate_history_production_contract(summary, root)

    def test_history_contract_rejects_direct_read_extent_or_op_rebind(self):
        for mutation in ("extent", "op-id"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                summary = history_production_fixture(root)
                direct = [
                    json.loads(line)
                    for line in (root / "direct-read-trace.jsonl")
                    .read_text(encoding="utf-8")
                    .splitlines()
                ]
                lease = next(
                    event["read_lease_id"]
                    for event in direct
                    if event.get("event") == "acquire" and event.get("file_id") == 107
                )
                lifecycle = [
                    json.loads(line)
                    for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
                ]
                if mutation == "extent":
                    for event in direct:
                        if event.get("read_lease_id") == lease:
                            event["extent_id"] = 999
                    for event in lifecycle:
                        if event.get("read_lease_id") == lease:
                            event["extent_id"] = 999
                else:
                    for event in lifecycle:
                        if event.get("read_lease_id") == lease:
                            event["op_id"] = 999
                (root / "direct-read-trace.jsonl").write_text(
                    "".join(json.dumps(event) + "\n" for event in direct),
                    encoding="utf-8",
                )
                (root / "trace.jsonl").write_text(
                    "".join(json.dumps(event) + "\n" for event in lifecycle),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(RuntimeError, "not bound"):
                    MODULE.validate_history_production_contract(summary, root)

    def test_history_contract_rejects_unconsumed_persist_or_publish(self):
        for event_name in ("persist", "publish"):
            with self.subTest(event=event_name), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                summary = history_production_fixture(root)
                events = [
                    json.loads(line)
                    for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
                ]
                extra = dict(next(event for event in events if event.get("event") == event_name))
                extra["op_id"] = 999
                extra["seq"] = max(event.get("seq", 0) for event in events) + 1
                events.append(extra)
                (root / "trace.jsonl").write_text(
                    "".join(json.dumps(event) + "\n" for event in events),
                    encoding="utf-8",
                )
                with self.assertRaises(RuntimeError):
                    MODULE.validate_history_production_contract(summary, root)

    def test_history_contract_rejects_direct_read_boolean_aliases(self):
        for mutation in ("process", "generation", "absent", "grant-generation"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                summary = history_production_fixture(root)
                direct = [
                    json.loads(line)
                    for line in (root / "direct-read-trace.jsonl")
                    .read_text(encoding="utf-8")
                    .splitlines()
                ]
                lifecycle = [
                    json.loads(line)
                    for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
                ]
                if mutation == "absent":
                    target = next(
                        event
                        for event in direct
                        if event.get("event") == "acquire_absent"
                        and event.get("process") == 0
                        and event.get("range_offset") == 0
                    )
                    target["process"] = False
                    target["range_offset"] = False
                else:
                    lease = next(
                        event["read_lease_id"]
                        for event in direct
                        if event.get("event") == "acquire"
                        and event.get("process") == 1
                    )
                    if mutation in {"process", "generation"}:
                        for event in direct:
                            if event.get("read_lease_id") == lease:
                                event[
                                    "process" if mutation == "process" else "extent_generation"
                                ] = True
                    else:
                        next(
                            event
                            for event in lifecycle
                            if event.get("event") == "grant_direct_read"
                            and event.get("read_lease_id") == lease
                        )["extent_generation"] = True
                (root / "direct-read-trace.jsonl").write_text(
                    "".join(json.dumps(event) + "\n" for event in direct),
                    encoding="utf-8",
                )
                (root / "trace.jsonl").write_text(
                    "".join(json.dumps(event) + "\n" for event in lifecycle),
                    encoding="utf-8",
                )
                with self.assertRaises(RuntimeError):
                    MODULE.validate_history_production_contract(summary, root)

    def test_concurrency_witness_requires_two_pending_requests_before_completion(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = concurrency_fixture(root)
            MODULE.validate_concurrency_witnesses(summary, root)
            summary["concurrency_witnesses"][0]["both_pending_before_completion"] = False
            with self.assertRaises(RuntimeError):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_witness_rejects_serialized_lifecycle_state(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = concurrency_fixture(root)
            lifecycle_events = [
                json.loads(line)
                for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            lifecycle_events[1]["active_candidate_op_ids"] = [1002]
            (root / "trace.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in lifecycle_events),
                encoding="utf-8",
            )
            with self.assertRaises(RuntimeError):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_witness_accepts_either_fresh_reserve_winner(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = concurrency_fixture(root, overlap_winner=1)
            MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_witness_rejects_loser_lifecycle_owner_drift(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = concurrency_fixture(root)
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
            with self.assertRaises(RuntimeError):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_witness_rejects_disjoint_retry_status(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = concurrency_fixture(root)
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
            with self.assertRaisesRegex(RuntimeError, "retry/replay"):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_witness_binds_each_disjoint_completion_chain(self):
        for mutation in (
            "missing-prepare",
            "missing-grant",
            "missing-publish",
            "rebound-publish",
        ):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                summary = concurrency_fixture(root)
                lifecycle_events = [
                    json.loads(line)
                    for line in (root / "trace.jsonl")
                    .read_text(encoding="utf-8")
                    .splitlines()
                ]
                target_name = {
                    "missing-prepare": "prepare",
                    "missing-grant": "grant_direct",
                }.get(mutation, "publish")
                target = next(
                    event
                    for event in lifecycle_events
                    if event.get("event") == target_name
                    and event.get("op_id") == 1002
                )
                if mutation.startswith("missing-"):
                    lifecycle_events.remove(target)
                else:
                    target["op_id"] = 1001
                (root / "trace.jsonl").write_text(
                    "".join(json.dumps(event) + "\n" for event in lifecycle_events),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(RuntimeError, "completion chain"):
                    MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_witness_binds_overlap_winner_chain_and_loser_read(self):
        for mutation in ("missing-winner-prepare", "wrong-reader"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                summary = concurrency_fixture(root)
                events = [
                    json.loads(line)
                    for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
                ]
                if mutation == "missing-winner-prepare":
                    events.remove(
                        next(
                            event
                            for event in events
                            if event.get("event") == "prepare"
                            and event.get("op_id") == 1003
                        )
                    )
                    message = "completion chain"
                else:
                    read = next(
                        event
                        for event in events
                        if event.get("event") == "grant_direct_read"
                        and event.get("op_id") == 1003
                    )
                    read["request_owner"] = 10001
                    message = "loser read"
                (root / "trace.jsonl").write_text(
                    "".join(json.dumps(event) + "\n" for event in events),
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(RuntimeError, message):
                    MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_chain_does_not_assume_layout_epoch_order(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = concurrency_fixture(root)
            events = [
                json.loads(line)
                for line in (root / "trace.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            for op_id, candidate_epoch, publish_epoch in (
                (1001, 9, 10),
                (1002, 2, 8),
            ):
                for event in events:
                    if event.get("op_id") == op_id:
                        event["layout_epoch"] = (
                            publish_epoch
                            if event.get("event") == "publish"
                            else candidate_epoch
                        )
            (root / "trace.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in events), encoding="utf-8"
            )
            MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_witness_rejects_summary_outcome_identity_drift(self):
        for field, value in (("owner", 99_999), ("op_id", 99_999)):
            with self.subTest(field=field), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                summary = concurrency_fixture(root)
                summary["concurrency_witnesses"][0]["outcomes"][0][field] = value
                with self.assertRaises(RuntimeError):
                    MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_witness_rejects_op_id_reuse_across_cases(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = concurrency_fixture(root)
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
            with self.assertRaisesRegex(RuntimeError, "not globally fresh"):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_witness_rejects_boolean_identity_aliases(self):
        for target in ("participant", "roles", "trace-sequence", "trace-process"):
            with self.subTest(target=target), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                summary = concurrency_fixture(root)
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
                with self.assertRaises(RuntimeError):
                    MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_witness_rejects_mismatched_overlap_range(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = concurrency_fixture(root)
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
            with self.assertRaisesRegex(RuntimeError, "overlap lifecycle range"):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_witness_rejects_duplicate_trace_members(self):
        for event_name, field in (
            ("pair_started", "participants"),
            ("pair_completed", "outcomes"),
        ):
            with self.subTest(event=event_name), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                summary = concurrency_fixture(root)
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
                with self.assertRaises(RuntimeError):
                    MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_witness_rejects_process_owner_swap(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = concurrency_fixture(root)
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
            with self.assertRaises(RuntimeError):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_concurrency_witness_rejects_unrelated_forged_coexistence(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            summary = concurrency_fixture(root)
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
            with self.assertRaises(RuntimeError):
                MODULE.validate_concurrency_witnesses(summary, root)

    def test_source_identity_prefers_feature_commit(self):
        with tempfile.TemporaryDirectory() as temporary:
            identity = Path(temporary) / "source-identity.json"
            feature = "b" * 40
            identity.write_text(
                json.dumps(
                    {
                        "baseline_commit": "a" * 40,
                        "commit": "c" * 40,
                        "feature_commit": feature,
                    }
                ),
                encoding="utf-8",
            )
            head, kind, _contents, digest = MODULE.source_identity(
                Path(temporary), None, identity
            )
            self.assertEqual(head, feature)
            self.assertEqual(kind, "provided_identity_file")
            self.assertIsNotNone(digest)


if __name__ == "__main__":
    unittest.main()
