#!/usr/bin/env python3
"""Check a production lifecycle JSONL history against the frozen model contract."""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any


REQUIRED = {
    "schema_version",
    "run_id",
    "seq",
    "monotonic_ns",
    "actor",
    "host",
    "pid",
    "op_id",
    "file_id",
    "logical_range",
    "layout_epoch",
    "extent_id",
    "extent_generation",
    "owner",
    "lease_id",
    "lease_epoch",
    "state_from",
    "state_to",
    "wal_lsn",
    "snapshot_lsn",
    "fault_point",
    "result",
    "error",
    "checksum",
    "persist_state",
    "committed",
    "published",
    "fenced",
    "event",
}
TERMINAL = {"success", "conflict", "eio", "stale", "not_found"}


@dataclass
class InvariantFailure(Exception):
    name: str
    seq: int
    message: str


def parse_range(value: str) -> tuple[int, int]:
    start, length = value.split(":", 1)
    parsed = (int(start), int(length))
    if parsed[0] < 0 or parsed[1] <= 0:
        raise ValueError("logical range must have non-negative start and positive length")
    return parsed


def overlaps(left: tuple[int, int], right: tuple[int, int]) -> bool:
    return left[0] < right[0] + right[1] and right[0] < left[0] + left[1]


def fail(name: str, event: dict[str, Any], message: str) -> None:
    raise InvariantFailure(name, int(event.get("seq", 0)), message)


def load_events(path: Path, trace_schema: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    previous = 0
    with path.open("r", encoding="utf-8") as source:
        for line_number, raw in enumerate(source, 1):
            if not raw.strip():
                continue
            try:
                event = json.loads(raw)
            except json.JSONDecodeError as error:
                raise InvariantFailure("trace_schema", 0, f"line {line_number}: {error}")
            missing = sorted(REQUIRED - event.keys())
            if missing:
                raise InvariantFailure(
                    "trace_schema", int(event.get("seq", 0)), f"missing fields: {missing}"
                )
            if event["schema_version"] != trace_schema:
                raise InvariantFailure(
                    "trace_schema",
                    int(event["seq"]),
                    f"unexpected schema {event['schema_version']}",
                )
            seq = int(event["seq"])
            if seq <= previous:
                raise InvariantFailure("trace_sequence", seq, "sequence is not strictly increasing")
            previous = seq
            try:
                parse_range(str(event["logical_range"]))
            except (ValueError, TypeError) as error:
                raise InvariantFailure("trace_schema", seq, str(error))
            events.append(event)
    if not events:
        raise InvariantFailure("trace_schema", 0, "empty trace")
    return events


def check(events: list[dict[str, Any]], contract: dict[str, Any]) -> None:
    legal = {tuple(pair) for pair in contract["legal_transitions"]}
    candidates = set(contract["candidate_states"])
    extents: dict[int, dict[str, Any]] = {}
    layouts: dict[tuple[int, str], tuple[int, int]] = {}
    terminal_ops: dict[int, str] = {}
    direct_grants: set[tuple[int, int, int]] = set()
    last_layout_epoch = 0

    for event in events:
        seq = int(event["seq"])
        state_from = str(event["state_from"])
        state_to = str(event["state_to"])
        extent_id = int(event["extent_id"])
        previous_extent = extents.get(extent_id) if extent_id else None
        if state_from != state_to and (state_from, state_to) not in legal:
            fail(
                "legal_transition",
                event,
                f"illegal transition {state_from}->{state_to}",
            )
        layout_epoch = int(event["layout_epoch"])
        if layout_epoch < last_layout_epoch:
            fail("epoch_monotonicity", event, "layout epoch decreased")
        last_layout_epoch = layout_epoch

        if state_to == "Published":
            if not event["committed"] or event["persist_state"] != "persisted":
                fail(
                    "published_implies_committed_and_persisted",
                    event,
                    "Published lacks committed or persisted evidence",
                )
            if not event["published"]:
                fail(
                    "published_implies_committed_and_persisted",
                    event,
                    "Published transition lacks published bit",
                )
        if state_to == "Free":
            if (
                int(event["owner"]) != 0
                or event["committed"]
                or event["published"]
                or not event["fenced"]
            ):
                fail(
                    "free_extent_has_no_binding_and_is_fenced",
                    event,
                    "Free extent retains owner/state or lacks fence",
                )
            if extent_id and (
                state_from != "Quarantined"
                or previous_extent is None
                or previous_extent["state_to"] != "Quarantined"
                or not previous_extent["fenced"]
            ):
                fail(
                    "reuse_requires_fenced_quarantine",
                    event,
                    "physical extent became Free without a previously fenced quarantine",
                )
        if state_to in candidates and event["published"]:
            fail("reader_uses_current_published_layout", event, "candidate is marked published")
        if state_to in {"Retired", "Quarantined"} and event["published"]:
            fail("reuse_requires_fenced_quarantine", event, "retired/quarantined extent is visible")

        direct_key = (
            extent_id,
            int(event["extent_generation"]),
            int(event["lease_epoch"]),
        )
        if event["event"] == "grant_direct":
            if (
                extent_id == 0
                or state_from != "Prepared"
                or state_to != "Prepared"
                or event["committed"]
                or event["published"]
                or event["persist_state"] != "not_persisted"
                or event["fenced"]
            ):
                fail(
                    "direct_grant_only_unpublished_prepared",
                    event,
                    "direct grant is not an unfenced unpublished Prepared candidate",
                )
            direct_grants.add(direct_key)
        elif event["event"] in {"store_direct", "duplicate_store_direct"}:
            initial = event["event"] == "store_direct"
            if (
                direct_key not in direct_grants
                or (initial and (state_from != "Prepared" or state_to != "Writing"))
                or (not initial and (state_from != "Writing" or state_to != "Writing"))
                or event["published"]
                or event["committed"]
                or not event["fenced"]
            ):
                fail(
                    "direct_seal_requires_grant_and_trusted_fence",
                    event,
                    "direct seal lacks its Prepared grant or trusted fence",
                )
        elif event["event"] in {"store", "duplicate_store"} and event["fenced"]:
            fail(
                "direct_seal_requires_grant_and_trusted_fence",
                event,
                "Blob store incorrectly asserted a direct trusted fence",
            )

        if extent_id:
            generation = int(event["extent_generation"])
            lease_epoch = int(event["lease_epoch"])
            previous = extents.get(extent_id)
            if previous is not None:
                if generation < int(previous["extent_generation"]):
                    fail(
                        "extent_generation_and_lease_epoch_are_monotonic",
                        event,
                        "extent generation decreased",
                    )
                if lease_epoch < int(previous["lease_epoch"]):
                    fail(
                        "extent_generation_and_lease_epoch_are_monotonic",
                        event,
                        "lease epoch decreased",
                    )
            extents[extent_id] = event

        key = (int(event["file_id"]), str(event["logical_range"]))
        if event["event"] == "publish":
            layouts[key] = (extent_id, int(event["extent_generation"]))
        elif event["event"] in {"retire", "truncate_retire", "unlink_retire"}:
            if layouts.get(key, (None, None))[0] == extent_id:
                layouts.pop(key, None)
        elif event["event"] == "read":
            if layouts.get(key) != (extent_id, int(event["extent_generation"])):
                fail(
                    "reader_uses_current_published_layout",
                    event,
                    "read did not use current published layout",
                )
            if state_to != "Published":
                fail(
                    "reader_uses_current_published_layout",
                    event,
                    "read observed a non-published extent",
                )
        elif event["event"] == "truncate" and key in layouts:
            fail(
                "destructive_transition_removes_live_layout",
                event,
                f"truncate left live layout {key}",
            )
        elif event["event"] == "unlink" and any(
            layout_key[0] == key[0] for layout_key in layouts
        ):
            fail(
                "destructive_transition_removes_live_layout",
                event,
                f"unlink left a live layout for file {key[0]}",
            )

        live = [
            current
            for current in extents.values()
            if current["state_to"] in candidates and int(current["file_id"]) != 0
        ]
        for index, left in enumerate(live):
            for right in live[index + 1 :]:
                if int(left["file_id"]) == int(right["file_id"]) and overlaps(
                    parse_range(str(left["logical_range"])),
                    parse_range(str(right["logical_range"])),
                ):
                    fail(
                        "one_conflicting_writable_candidate",
                        event,
                        f"conflicting extents {left['extent_id']} and {right['extent_id']}",
                    )

        op_id = int(event["op_id"])
        result = str(event["result"])
        if op_id and event["event"] != "fault_trigger" and result in TERMINAL:
            previous_result = terminal_ops.get(op_id)
            if previous_result is not None and previous_result != result:
                fail(
                    "operation_terminal_result_is_stable",
                    event,
                    f"terminal result changed {previous_result}->{result}",
                )
            terminal_ops[op_id] = result

    for key, (extent_id, generation) in layouts.items():
        extent = extents.get(extent_id)
        if (
            extent is None
            or extent["state_to"] != "Published"
            or int(extent["extent_generation"]) != generation
            or (int(extent["file_id"]), str(extent["logical_range"])) != key
        ):
            failing = events[-1]
            fail(
                "layout_references_matching_published_extent",
                failing,
                f"layout {key} references invalid extent {extent_id}",
            )


def counterexample(events: list[dict[str, Any]], failure: InvariantFailure) -> str:
    failing = next((event for event in events if int(event["seq"]) == failure.seq), None)
    extent_id = int(failing["extent_id"]) if failing else 0
    causal = [
        event
        for event in events
        if int(event["seq"]) <= failure.seq
        and (extent_id == 0 or int(event["extent_id"]) in {0, extent_id})
    ][-8:]
    lines = [
        f"invariant={failure.name}",
        f"seq={failure.seq}",
        f"error={failure.message}",
        "causal_events:",
    ]
    lines.extend(json.dumps(event, sort_keys=True, separators=(",", ":")) for event in causal)
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--trace", type=Path, required=True)
    parser.add_argument("--contract", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--counterexample", type=Path, required=True)
    args = parser.parse_args()
    contract = json.loads(args.contract.read_text(encoding="utf-8"))
    invariants = [
        {"name": name, "verdict": "passed"} for name in contract["invariants"]
    ]
    failure: InvariantFailure | None = None
    events: list[dict[str, Any]] = []
    try:
        events = load_events(args.trace, contract["trace_schema"])
        check(events, contract)
    except InvariantFailure as error:
        failure = error
        for invariant in invariants:
            if invariant["name"] == error.name:
                invariant["verdict"] = "failed"
                invariant["seq"] = error.seq
                invariant["error"] = error.message
    verdict = "passed" if failure is None else "failed"
    result = {
        "schema_version": "legofs.lifecycle.invariants.v1",
        "checker": "check_lifecycle_trace.py/v2",
        "contract": contract["schema_version"],
        "verdict": verdict,
        "event_count": len(events),
        "invariants": invariants,
        "first_failure_seq": failure.seq if failure else None,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    if failure is None:
        args.counterexample.write_text("no counterexample\n", encoding="utf-8")
        return 0
    args.counterexample.write_text(counterexample(events, failure), encoding="utf-8")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
