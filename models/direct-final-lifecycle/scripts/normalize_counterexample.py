#!/usr/bin/env python3
"""Extract and causally minimize TRACE_JSON records from a P checker bug log."""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys
from typing import Any


TRACE_RE = re.compile(r"TRACE_JSON\s+(\{.*\})")
REQUIRED_FIELDS = {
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
    "event",
}


class TraceError(ValueError):
    pass


def extract_records(text: str) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for line_number, line in enumerate(text.splitlines(), start=1):
        match = TRACE_RE.search(line)
        if not match:
            continue
        try:
            record = json.loads(match.group(1))
        except json.JSONDecodeError as exc:
            raise TraceError(f"line {line_number}: invalid TRACE_JSON: {exc}") from exc
        missing = sorted(REQUIRED_FIELDS - record.keys())
        if missing:
            raise TraceError(
                f"line {line_number}: TRACE_JSON missing fields: {', '.join(missing)}"
            )
        if record["schema_version"] != "legofs.lifecycle.v1":
            raise TraceError(
                f"line {line_number}: unsupported schema {record['schema_version']!r}"
            )
        records.append(record)
    if not records:
        raise TraceError("no TRACE_JSON records found")
    return records


def find_violation(records: list[dict[str, Any]], expected_fault: str) -> int:
    candidates = [
        index
        for index, record in enumerate(records)
        if record["fault_point"] == expected_fault
    ]
    if not candidates:
        raise TraceError(f"fault point {expected_fault!r} not found")
    violation_index = candidates[-1]
    violation = records[violation_index]
    if not (
        violation["event"] == "publish"
        and violation["state_to"] == "Published"
        and violation["persist_state"] != "persisted"
    ):
        raise TraceError(
            "expected publish-before-persist violation is not the selected fault record"
        )
    return violation_index


def causal_minimize(
    records: list[dict[str, Any]], violation_index: int
) -> list[dict[str, Any]]:
    """Keep the shortest state-transition chain that reaches the violation.

    The reducer deliberately removes scheduling noise, other extents, anchors,
    duplicate requests, reads, and same-state observations. It retains only
    transitions for the violating `(op, extent, generation)` and walks their
    state dependencies backwards. This is a causal trace reducer, not a second
    correctness oracle; P remains the verdict and replay authority.
    """

    violation = records[violation_index]
    identity = (
        violation["op_id"],
        violation["extent_id"],
        violation["extent_generation"],
    )
    candidates = [
        record
        for record in records[: violation_index + 1]
        if (
            record["op_id"],
            record["extent_id"],
            record["extent_generation"],
        )
        == identity
        and record["state_from"] != record["state_to"]
    ]
    if not candidates or candidates[-1] is not violation:
        raise TraceError("violation is not a state-changing extent transition")

    selected = [violation]
    required_state = violation["state_from"]
    for record in reversed(candidates[:-1]):
        if record["state_to"] != required_state:
            continue
        selected.append(record)
        required_state = record["state_from"]
        if required_state == "Free":
            break
    selected.reverse()
    if selected[0]["state_from"] != "Free":
        raise TraceError("could not reconstruct causal chain from Free")
    for left, right in zip(selected, selected[1:]):
        if left["state_to"] != right["state_from"]:
            raise TraceError("reduced transitions are not a contiguous state chain")

    normalized: list[dict[str, Any]] = []
    for new_seq, record in enumerate(selected, start=1):
        item = dict(record)
        item["source_seq"] = item["seq"]
        item["seq"] = new_seq
        item["monotonic_ns"] = new_seq
        normalized.append(item)
    return normalized


def write_jsonl(records: list[dict[str, Any]], destination: pathlib.Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", encoding="utf-8", newline="\n") as output:
        for record in records:
            output.write(json.dumps(record, sort_keys=True, separators=(",", ":")))
            output.write("\n")


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("bug_log", type=pathlib.Path)
    parser.add_argument("output", type=pathlib.Path)
    parser.add_argument(
        "--expect-fault", default="mutant_publish_before_persist"
    )
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    try:
        records = extract_records(args.bug_log.read_text(encoding="utf-8"))
        violation_index = find_violation(records, args.expect_fault)
        minimized = causal_minimize(records, violation_index)
        write_jsonl(minimized, args.output)
    except (OSError, TraceError) as exc:
        print(f"normalize_counterexample: {exc}", file=sys.stderr)
        return 1
    print(
        json.dumps(
            {
                "input_records": len(records),
                "output_records": len(minimized),
                "fault_point": args.expect_fault,
                "output": str(args.output),
            },
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
