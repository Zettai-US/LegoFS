#!/usr/bin/env python3
"""Run a bounded lifecycle validation and package host-specific evidence."""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
from typing import Any, Iterable
import uuid


MIB = 1024 * 1024
POOL_BYTES = 32 * MIB
EXPECTED_CASES = {
    "disjoint-direct",
    "overlap-conflict",
    "publication-visibility",
    "rename-stable-id",
    "truncate-invalidates",
    "unlink-invalidates",
    "lost-publish-reply",
}
CASE_CONTRACT = {
    "disjoint-direct": "observe_stale_disjoint_value_after_both_writes",
    "overlap-conflict": "observe_rejected_writer",
    "publication-visibility": "retain_old_value_after_completed_publish",
    "rename-stable-id": "lose_data_after_rename",
    "truncate-invalidates": "expose_retired_data_after_truncate",
    "unlink-invalidates": "expose_data_after_unlink",
    "lost-publish-reply": "mark_recovered_publish_definitely_failed",
}
RAS_PATTERN = re.compile(
    r"mce|machine check|edac|ecc (?:error|event)|poison|memory failure|"
    r"hardware error|aer:.*(?:error|fatal)|cxl.*(?:error|fail|poison)",
    re.IGNORECASE,
)
SCHEMA_VERSION = "legofs.lifecycle.host-validation.v1"


class ValidationError(RuntimeError):
    pass


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(MIB), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write_json(path: Path, value: Any) -> None:
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def command_output(command: list[str], timeout: int = 60) -> dict[str, Any]:
    try:
        completed = subprocess.run(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired as error:
        raise ValidationError(f"command timed out after {timeout}s: {command}") from error
    return {
        "command": command,
        "rc": completed.returncode,
        "stdout": completed.stdout,
        "stderr": completed.stderr,
    }


def required_command(command: list[str], timeout: int = 60) -> dict[str, Any]:
    result = command_output(command, timeout)
    if result["rc"] != 0:
        raise ValidationError(
            f"command failed rc={result['rc']}: {command}: {result['stderr'][-2000:]}"
        )
    return result


def parse_linux_list(value: str) -> set[int]:
    result: set[int] = set()
    for field in value.strip().split(","):
        if not field:
            continue
        parts = field.split("-", 1)
        try:
            start = int(parts[0], 10)
            end = int(parts[1], 10) if len(parts) == 2 else start
        except ValueError as error:
            raise ValidationError(f"invalid Linux list: {value!r}") from error
        if start < 0 or end < start:
            raise ValidationError(f"invalid Linux list: {value!r}")
        result.update(range(start, end + 1))
    return result


def status_list(status: str, key: str) -> set[int]:
    prefix = key + ":"
    matches = [line.split(":", 1)[1].strip() for line in status.splitlines() if line.startswith(prefix)]
    if len(matches) != 1:
        raise ValidationError(f"missing or duplicate {key} in process status")
    return parse_linux_list(matches[0])


def optional_status_list(status: str, key: str) -> set[int] | None:
    prefix = key + ":"
    matches = [line.split(":", 1)[1].strip() for line in status.splitlines() if line.startswith(prefix)]
    if not matches:
        return None
    if len(matches) != 1:
        raise ValidationError(f"duplicate {key} in process status")
    return parse_linux_list(matches[0])


def strict_descendant(path: Path, root: Path, label: str) -> Path:
    resolved = path.resolve(strict=False)
    resolved_root = root.resolve(strict=True)
    if resolved == resolved_root or resolved_root not in resolved.parents:
        raise ValidationError(f"{label} must be a strict child of {resolved_root}: {resolved}")
    return resolved


def validate_paths(
    claim: str, run_root: Path, bundle_dir: Path, allowed_root: Path
) -> tuple[Path, Path, Path]:
    allowed = allowed_root.resolve(strict=True)
    bundle = strict_descendant(bundle_dir, allowed, "bundle directory")
    if claim == "cxl-numa-samehost":
        run = run_root.resolve(strict=False)
        if run.parent != Path("/dev/shm"):
            raise ValidationError("CXL-NUMA run root must be a direct child of /dev/shm")
    else:
        run = strict_descendant(run_root, allowed, "run root")
    if run == bundle or run in bundle.parents or bundle in run.parents:
        raise ValidationError("run root and bundle directory must not contain one another")
    if run.exists() or bundle.exists():
        raise ValidationError("run root and bundle directory must both be fresh")
    return run, bundle, allowed


def mount_record(path: Path) -> dict[str, str]:
    output = required_command(
        ["findmnt", "-T", str(path), "-n", "-o", "FSTYPE,TARGET,SOURCE,OPTIONS"]
    )["stdout"].strip()
    fields = output.split(maxsplit=3)
    if len(fields) < 3:
        raise ValidationError(f"cannot parse findmnt output for {path}: {output!r}")
    return {
        "filesystem": fields[0],
        "target": fields[1],
        "source": fields[2],
        "options": fields[3] if len(fields) == 4 else "",
    }


def read_optional(path: Path) -> str | None:
    try:
        return path.read_text(encoding="ascii", errors="replace").strip()
    except FileNotFoundError:
        return None


def disk_record(path: Path) -> dict[str, Any]:
    usage = shutil.disk_usage(path)
    return {
        "path": str(path),
        "total": usage.total,
        "used": usage.used,
        "free": usage.free,
    }


def edac_counters() -> dict[str, int]:
    counters: dict[str, int] = {}
    for pattern in (
        "/sys/devices/system/edac/mc/mc*/ce_count",
        "/sys/devices/system/edac/mc/mc*/ue_count",
    ):
        for path in sorted(Path("/").glob(pattern.lstrip("/"))):
            text = read_optional(path)
            if text is None:
                continue
            try:
                counters[str(path)] = int(text, 10)
            except ValueError as error:
                raise ValidationError(f"invalid EDAC counter {path}: {text!r}") from error
    return counters


def ras_snapshot() -> dict[str, Any]:
    journal = required_command(["journalctl", "-k", "-b", "--no-pager"], timeout=120)
    lines = [line for line in journal["stdout"].splitlines() if RAS_PATTERN.search(line)]
    return {"captured_at": utc_now(), "kernel_lines": lines, "edac": edac_counters()}


def ras_delta(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    before_lines = Counter(before.get("kernel_lines", []))
    after_lines = Counter(after.get("kernel_lines", []))
    new_lines = list((after_lines - before_lines).elements())
    keys = sorted(set(before.get("edac", {})) | set(after.get("edac", {})))
    counter_delta = {
        key: int(after.get("edac", {}).get(key, 0)) - int(before.get("edac", {}).get(key, 0))
        for key in keys
    }
    accepted = not new_lines and all(value == 0 for value in counter_delta.values())
    return {
        "accepted": accepted,
        "new_kernel_lines": new_lines,
        "edac_delta": counter_delta,
    }


def node_cpu_lists(online: Iterable[int]) -> dict[str, str | None]:
    return {
        str(node): read_optional(Path(f"/sys/devices/system/node/node{node}/cpulist"))
        for node in sorted(online)
    }


def host_snapshot(run_parent: Path, allowed_root: Path, include_numa: bool) -> dict[str, Any]:
    status = Path("/proc/self/status").read_text(encoding="ascii", errors="replace")
    online_text = read_optional(Path("/sys/devices/system/node/online"))
    if include_numa and online_text is None:
        raise ValidationError("NUMA validation requires /sys/devices/system/node/online")
    online = parse_linux_list(online_text) if online_text is not None else set()
    allowed_cpus = optional_status_list(status, "Cpus_allowed_list")
    allowed_memories = optional_status_list(status, "Mems_allowed_list")
    if include_numa and (allowed_cpus is None or allowed_memories is None):
        raise ValidationError("NUMA validation requires CPU and memory allowed lists")
    record: dict[str, Any] = {
        "captured_at": utc_now(),
        "hostname": platform.node(),
        "architecture": platform.machine(),
        "uname": " ".join(platform.uname()),
        "online_nodes": online_text,
        "allowed_cpus": sorted(allowed_cpus) if allowed_cpus is not None else None,
        "allowed_memories": sorted(allowed_memories) if allowed_memories is not None else None,
        "node_cpu_lists": node_cpu_lists(online),
        "run_filesystem": mount_record(run_parent),
        "allowed_root_filesystem": mount_record(allowed_root),
        "root_disk": disk_record(Path("/")),
        "allowed_root_disk": disk_record(allowed_root),
        "cxl_mem0_ram_size": read_optional(Path("/sys/bus/cxl/devices/mem0/ram/size")),
        "cxl_mem0_pmem_size": read_optional(Path("/sys/bus/cxl/devices/mem0/pmem/size")),
    }
    if include_numa:
        record["numactl_hardware"] = required_command(["numactl", "--hardware"])["stdout"]
    return record


def validate_host(
    *,
    claim: str,
    snapshot: dict[str, Any],
    expected_arch: str,
    cpu_node: int | None,
    memory_node: int | None,
) -> None:
    if snapshot["architecture"] != expected_arch:
        raise ValidationError(
            f"host architecture {snapshot['architecture']} does not match {expected_arch}"
        )
    if claim == "cxl-numa-samehost":
        if snapshot["cxl_mem0_ram_size"] != "0x8000000000":
            raise ValidationError("host mem0 is not the expected 512 GiB volatile RAM")
        if snapshot["cxl_mem0_pmem_size"] != "0x0":
            raise ValidationError("host mem0 unexpectedly exposes persistent capacity")
        if snapshot["run_filesystem"]["filesystem"] != "tmpfs":
            raise ValidationError("CXL-NUMA run root is not backed by tmpfs")
        if cpu_node is None or memory_node is None:
            raise ValidationError("CXL-NUMA validation requires CPU and memory nodes")
        online = parse_linux_list(snapshot["online_nodes"])
        allowed_memory = set(snapshot["allowed_memories"])
        allowed_cpus = set(snapshot["allowed_cpus"])
        if cpu_node not in online or memory_node not in online:
            raise ValidationError("requested CPU or memory node is offline")
        if memory_node not in allowed_memory:
            raise ValidationError("requested memory node is outside the allowed memset")
        cpu_text = snapshot["node_cpu_lists"].get(str(cpu_node))
        if cpu_text is None or not parse_linux_list(cpu_text).intersection(allowed_cpus):
            raise ValidationError("requested CPU node has no allowed CPU")
        if memory_node == 4 and snapshot["node_cpu_lists"].get("4") not in ("", None):
            raise ValidationError("CXL memory node 4 unexpectedly contains CPUs")


def generator_command(
    generator: Path,
    run_root: Path,
    cpu_node: int | None,
    memory_node: int | None,
) -> list[str]:
    command = [str(generator), "--output-dir", str(run_root)]
    if memory_node is None:
        return command
    if cpu_node is None:
        raise ValidationError("--cpu-node is required with --memory-node")
    return [
        "numactl",
        f"--cpunodebind={cpu_node}",
        f"--membind={memory_node}",
        "--",
        *command,
    ]


def validate_generator_summary(summary: dict[str, Any]) -> None:
    if summary.get("schema_version") != "legofs.lifecycle.multiclient-history.v1":
        raise ValidationError("unexpected generator summary schema")
    if summary.get("verdict") != "accepted":
        raise ValidationError("lifecycle generator did not report accepted")
    if summary.get("pool_size") != POOL_BYTES or summary.get("max_extents") != 24:
        raise ValidationError("lifecycle generator changed the frozen pool bound")
    if summary.get("owners") != {"0": 10001, "1": 20002}:
        raise ValidationError("lifecycle generator did not use the two frozen owners")
    names = {case.get("name") for case in summary.get("cases", [])}
    if names != EXPECTED_CASES:
        raise ValidationError(f"unexpected lifecycle case set: {sorted(names)}")
    if summary.get("direct_owners") != [10001, 20002]:
        raise ValidationError("both owners did not execute direct candidates")
    grants = summary.get("direct_grants")
    stores = summary.get("direct_stores")
    if not isinstance(grants, int) or grants <= 0 or grants != stores:
        raise ValidationError("direct grant/store counts are invalid")
    audit = summary.get("final_audit", {})
    if audit.get("pending_operations") != 0 or audit.get("reusable_extents") != 0:
        raise ValidationError("final lifecycle audit crossed the no-reuse envelope")
    live = audit.get("backend_live_extents")
    if not isinstance(live, int) or live <= 0 or live > 24:
        raise ValidationError("final backend extent count is outside the frozen bound")


def validate_case_contract(cases: object, production: Path) -> None:
    if not isinstance(cases, list) or len(cases) != len(CASE_CONTRACT):
        raise ValidationError("generator checker case contract drifted")
    observed = {}
    history_hashes = []
    for case in cases:
        if not isinstance(case, dict) or set(case) != {
            "name",
            "positive_history",
            "negative_history",
            "negative_mutation",
        }:
            raise ValidationError("generator checker case contract drifted")
        name = case.get("name")
        if name not in CASE_CONTRACT or name in observed:
            raise ValidationError("generator checker case contract drifted")
        expected = {
            "name": name,
            "positive_history": f"histories/positive/{name}.edn",
            "negative_history": f"histories/negative/{name}.edn",
            "negative_mutation": CASE_CONTRACT[name],
        }
        if case != expected:
            raise ValidationError("generator checker case contract drifted")
        observed[name] = case
        for field in ("positive_history", "negative_history"):
            history = production / case[field]
            if not history.is_file() or history.is_symlink():
                raise ValidationError("generator checker history is missing or unsafe")
            history_hashes.append(sha256_file(history))
    if set(observed) != set(CASE_CONTRACT) or len(set(history_hashes)) != 14:
        raise ValidationError(
            "generator checker histories are not seven independent pairs"
        )


def validate_concurrency_witnesses(summary: dict[str, Any], production: Path) -> None:
    def logical_range(event: dict[str, Any]) -> tuple[int, int]:
        encoded = event.get("logical_range")
        if not isinstance(encoded, str) or re.fullmatch(
            r"(0|[1-9][0-9]*):([1-9][0-9]*)", encoded
        ) is None:
            raise ValidationError("lifecycle concurrency range is not canonical")
        start, length = (int(part) for part in encoded.split(":"))
        if start + length > 2**64:
            raise ValidationError("lifecycle concurrency range exceeds u64")
        return start, length

    if summary.get("concurrency_schema_version") != "legofs.lifecycle.concurrency.v1":
        raise ValidationError("generator concurrency schema drifted")
    witnesses = summary.get("concurrency_witnesses")
    if not isinstance(witnesses, list) or len(witnesses) != 2:
        raise ValidationError("generator did not provide exactly two concurrency witnesses")
    by_case = {witness.get("case"): witness for witness in witnesses}
    if set(by_case) != {"disjoint-direct", "overlap-conflict"}:
        raise ValidationError("generator concurrency witness case set drifted")
    for witness in witnesses:
        participants = witness.get("participants")
        if (
            witness.get("both_pending_before_completion") is not True
            or witness.get("both_operations_fresh") is not True
            or witness.get("scope") != "tokio_client_rpc_future"
            or not isinstance(participants, list)
            or len(participants) != 2
            or any(
                type(entry.get("process")) is not int
                or type(entry.get("owner")) is not int
                for entry in participants
            )
            or {entry.get("process") for entry in participants} != {0, 1}
            or {entry.get("owner") for entry in participants} != {10_001, 20_002}
            or {(entry.get("process"), entry.get("owner")) for entry in participants}
            != {(0, 10_001), (1, 20_002)}
            or any(
                type(entry.get("op_id")) is not int or entry["op_id"] <= 0
                for entry in participants
            )
            or len({entry["op_id"] for entry in participants}) != 2
        ):
            raise ValidationError("generator concurrency participant identity drifted")
        outcomes = witness.get("outcomes")
        participant_identities = {
            (entry["process"], entry["owner"], entry["op_id"])
            for entry in participants
        }
        if (
            not isinstance(outcomes, list)
            or len(outcomes) != 2
            or {
                (entry.get("process"), entry.get("owner"), entry.get("op_id"))
                for entry in outcomes
            }
            != participant_identities
            or any(
                type(entry.get("process")) is not int
                or type(entry.get("owner")) is not int
                or type(entry.get("op_id")) is not int
                or not isinstance(entry.get("status"), str)
                or not isinstance(entry.get("error"), str)
                for entry in outcomes
            )
        ):
            raise ValidationError("generator concurrency outcome identity drifted")
    participant_op_ids = [
        entry["op_id"]
        for witness in witnesses
        for entry in witness["participants"]
    ]
    if len(participant_op_ids) != 4 or len(set(participant_op_ids)) != 4:
        raise ValidationError(
            "generator concurrency operation IDs are not globally fresh"
        )
    disjoint = by_case["disjoint-direct"]
    if (
        disjoint.get("rpc") != "lifecycle_direct_write"
        or [entry.get("status") for entry in disjoint.get("outcomes", [])]
        != ["success", "success"]
        or disjoint.get("winner_process") is not None
        or disjoint.get("loser_process") is not None
    ):
        raise ValidationError("disjoint direct-write concurrency outcome drifted")
    overlap = by_case["overlap-conflict"]
    overlap_outcomes = overlap.get("outcomes")
    if (
        overlap.get("rpc") != "lifecycle_reserve"
        or not isinstance(overlap_outcomes, list)
        or len(overlap_outcomes) != 2
        or sorted(entry.get("status") for entry in overlap_outcomes)
        != ["conflict", "pending"]
        or type(overlap.get("winner_process")) is not int
        or type(overlap.get("loser_process")) is not int
        or {overlap.get("winner_process"), overlap.get("loser_process")} != {0, 1}
        or overlap.get("loser_error") != "range_conflict"
    ):
        raise ValidationError("overlapping reserve concurrency outcome drifted")
    for entry in overlap_outcomes:
        expected_process = (
            overlap["winner_process"]
            if entry.get("status") == "pending"
            else overlap["loser_process"]
        )
        expected_error = "" if entry.get("status") == "pending" else "range_conflict"
        if entry.get("process") != expected_process or entry.get("error") != expected_error:
            raise ValidationError("overlapping reserve winner/loser identity drifted")

    if summary.get("concurrency_trace") != "concurrency-trace.jsonl":
        raise ValidationError("generator concurrency trace path drifted")
    trace_path = production / "concurrency-trace.jsonl"
    if not trace_path.is_file():
        raise ValidationError("generator concurrency trace is missing")
    try:
        events = [json.loads(line) for line in trace_path.read_text(encoding="utf-8").splitlines()]
    except json.JSONDecodeError as error:
        raise ValidationError(f"malformed generator concurrency trace: {error}") from error
    if (
        len(events) != 12
        or any(type(event.get("seq")) is not int for event in events)
        or [event.get("seq") for event in events] != list(range(1, 13))
    ):
        raise ValidationError("generator concurrency trace sequence drifted")
    expected_groups = {
        ("disjoint-direct", "begin_direct"): [
            {**entry, "status": "pending", "error": ""}
            for entry in by_case["disjoint-direct"]["participants"]
        ],
        ("disjoint-direct", "finish_direct"): by_case["disjoint-direct"][
            "outcomes"
        ],
        ("overlap-conflict", "reserve"): by_case["overlap-conflict"]["outcomes"],
    }
    for (case, phase), expected_outcomes in expected_groups.items():
        group = [
            event
            for event in events
            if event.get("case") == case and event.get("phase") == phase
        ]
        started = [event for event in group if event.get("event") == "pair_started"]
        pending = [event for event in group if event.get("event") == "rpc_pending"]
        completed = [event for event in group if event.get("event") == "pair_completed"]
        if len(group) != 4 or len(started) != 1 or len(pending) != 2 or len(completed) != 1:
            raise ValidationError(f"incomplete concurrency trace group {case}/{phase}")
        if started[0].get("scope") != "tokio_client_rpc_future":
            raise ValidationError(f"concurrency trace scope drifted for {case}/{phase}")
        if not (
            started[0]["seq"] < min(event["seq"] for event in pending)
            and max(event["seq"] for event in pending) < completed[0]["seq"]
        ):
            raise ValidationError(
                f"concurrency pending/completion order drifted for {case}/{phase}"
            )
        participants = by_case[case]["participants"]
        started_participants = started[0].get("participants")
        completed_outcomes = completed[0].get("outcomes")
        if (
            not isinstance(started_participants, list)
            or len(started_participants) != 2
            or not isinstance(completed_outcomes, list)
            or len(completed_outcomes) != 2
            or any(
                type(entry.get("process")) is not int
                or type(entry.get("owner")) is not int
                or type(entry.get("op_id")) is not int
                for entry in started_participants + pending + completed_outcomes
            )
        ):
            raise ValidationError(
                f"concurrency trace identity/outcome drifted for {case}/{phase}"
            )
        expected_identity = {
            (entry["process"], entry["owner"], entry["op_id"]) for entry in participants
        }
        observed_started = {
            (entry.get("process"), entry.get("owner"), entry.get("op_id"))
            for entry in started_participants
        }
        observed_identity = {
            (entry.get("process"), entry.get("owner"), entry.get("op_id")) for entry in pending
        }
        identity = lambda entry: (
            entry.get("process"),
            entry.get("owner"),
            entry.get("op_id"),
            entry.get("status"),
            entry.get("error"),
        )
        observed_outcomes = {identity(entry) for entry in completed_outcomes}
        expected_outcomes = {identity(entry) for entry in expected_outcomes}
        if (
            observed_started != expected_identity
            or observed_identity != expected_identity
            or observed_outcomes != expected_outcomes
        ):
            raise ValidationError(
                f"concurrency trace identity/outcome drifted for {case}/{phase}"
            )

    lifecycle_trace = production / "trace.jsonl"
    if not lifecycle_trace.is_file():
        raise ValidationError("lifecycle trace for concurrency proof is missing")
    try:
        lifecycle_events = [
            json.loads(line)
            for line in lifecycle_trace.read_text(encoding="utf-8").splitlines()
        ]
    except json.JSONDecodeError as error:
        raise ValidationError(f"malformed lifecycle concurrency trace: {error}") from error
    retries = [
        event
        for event in lifecycle_events
        if event.get("event") == "retry_status"
        and event.get("op_id") in set(participant_op_ids)
    ]
    if retries:
        raise ValidationError(
            "fresh concurrency evidence contains retry/replay status"
        )
    disjoint_identity = {
        entry["op_id"]: entry["owner"]
        for entry in by_case["disjoint-direct"]["participants"]
    }
    disjoint_snapshots = []
    disjoint_reserves = []
    for op_id, owner in disjoint_identity.items():
        reserves = [
            event
            for event in lifecycle_events
            if event.get("event") == "reserve" and event.get("op_id") == op_id
        ]
        if (
            len(reserves) != 1
            or reserves[0].get("owner") != owner
            or reserves[0].get("result") != "pending"
        ):
            raise ValidationError("disjoint lifecycle reserve identity drifted")
        disjoint_reserves.append(reserves[0])
        disjoint_snapshots.append(set(reserves[0].get("active_candidate_op_ids", [])))
    disjoint_ranges = [logical_range(event) for event in disjoint_reserves]
    if (
        any(type(event.get("op_id")) is not int for event in disjoint_reserves)
        or any(
            type(event.get("file_id")) is not int or event["file_id"] <= 0
            for event in disjoint_reserves
        )
        or len({event["file_id"] for event in disjoint_reserves}) != 1
        or any(
            type(event.get("layout_epoch")) is not int
            or event["layout_epoch"] <= 0
            for event in disjoint_reserves
        )
        or len({event["layout_epoch"] for event in disjoint_reserves}) != 1
        or not (
            disjoint_ranges[0][0] + disjoint_ranges[0][1] <= disjoint_ranges[1][0]
            or disjoint_ranges[1][0] + disjoint_ranges[1][1] <= disjoint_ranges[0][0]
        )
    ):
        raise ValidationError("disjoint lifecycle range contract drifted")
    chain_names = ("reserve", "store_direct", "persist", "commit", "publish")
    expected_results = ("pending", "pending", "pending", "pending", "success")
    for op_id, owner in disjoint_identity.items():
        matches = {
            name: [
                event
                for event in lifecycle_events
                if event.get("event") == name and event.get("op_id") == op_id
            ]
            for name in chain_names
        }
        if any(len(matches[name]) != 1 for name in chain_names):
            raise ValidationError("disjoint direct completion chain drifted")
        chain = [matches[name][0] for name in chain_names]
        sequences = [event.get("seq") for event in chain]
        layout_epochs = [event.get("layout_epoch") for event in chain]
        reserve = chain[0]
        if (
            any(type(event.get("op_id")) is not int for event in chain)
            or any(event["op_id"] != op_id for event in chain)
            or any(type(sequence) is not int or sequence <= 0 for sequence in sequences)
            or any(left >= right for left, right in zip(sequences, sequences[1:]))
            or [event.get("owner") for event in chain] != [owner, owner, owner, owner, 0]
            or any(
                type(event.get("file_id")) is not int
                or event["file_id"] != reserve["file_id"]
                for event in chain
            )
            or any(
                event.get("logical_range") != reserve["logical_range"]
                for event in chain
            )
            or any(
                type(event.get("extent_id")) is not int
                or event["extent_id"] <= 0
                or event["extent_id"] != reserve["extent_id"]
                for event in chain
            )
            or any(
                type(event.get("extent_generation")) is not int
                or event["extent_generation"] <= 0
                or event["extent_generation"] != reserve["extent_generation"]
                for event in chain
            )
            or any(
                type(epoch) is not int or epoch <= 0 for epoch in layout_epochs
            )
            or any(left > right for left, right in zip(layout_epochs, layout_epochs[1:]))
            or layout_epochs[-1] <= layout_epochs[-2]
            or tuple(event.get("result") for event in chain) != expected_results
            or any(event.get("error") != "" for event in chain)
        ):
            raise ValidationError("disjoint direct completion chain drifted")
    snapshots = []
    for event in lifecycle_events:
        snapshot = event.get("active_candidate_op_ids")
        if not isinstance(snapshot, list):
            continue
        if (
            any(type(op_id) is not int or op_id <= 0 for op_id in snapshot)
            or len(snapshot) != len(set(snapshot))
        ):
            raise ValidationError("candidate concurrency snapshot is malformed")
        snapshots.append(set(snapshot))
    if not any(
        set(disjoint_identity).issubset(snapshot) for snapshot in disjoint_snapshots
    ):
        raise ValidationError(
            "disjoint direct operations never coexisted in locked lifecycle state"
        )
    overlap_participants = {
        entry["process"]: entry for entry in by_case["overlap-conflict"]["participants"]
    }
    winner_op_id = overlap_participants[overlap["winner_process"]]["op_id"]
    loser_op_id = overlap_participants[overlap["loser_process"]]["op_id"]
    winner_reserves = [
        event
        for event in lifecycle_events
        if event.get("event") == "reserve" and event.get("op_id") == winner_op_id
    ]
    loser_rejections = [
        event
        for event in lifecycle_events
        if event.get("event") == "reserve_rejected"
        and event.get("op_id") == loser_op_id
        and event.get("result") == "conflict"
        and event.get("error") == "range_conflict"
    ]
    if len(winner_reserves) == 1 and len(loser_rejections) == 1:
        winner_event = winner_reserves[0]
        loser_event = loser_rejections[0]
        if (
            type(winner_event.get("op_id")) is not int
            or type(loser_event.get("op_id")) is not int
            or type(winner_event.get("file_id")) is not int
            or winner_event["file_id"] <= 0
            or winner_event["file_id"] != loser_event.get("file_id")
            or type(winner_event.get("layout_epoch")) is not int
            or winner_event["layout_epoch"] <= 0
            or winner_event["layout_epoch"] != loser_event.get("layout_epoch")
            or logical_range(winner_event) != logical_range(loser_event)
        ):
            raise ValidationError("overlap lifecycle range contract drifted")
    winner_identity = overlap_participants[overlap["winner_process"]]
    loser_identity = overlap_participants[overlap["loser_process"]]
    if (
        len(winner_reserves) != 1
        or winner_reserves[0].get("owner") != winner_identity["owner"]
        or winner_reserves[0].get("result") != "pending"
        or len(loser_rejections) != 1
        or loser_rejections[0].get("owner") != loser_identity["owner"]
    ):
        raise ValidationError(
            "overlap conflict was not produced by two fresh competing reserves"
        )


def run_placement(
    verifier: Path,
    pool: Path,
    expected_node: int,
    output: Path,
) -> dict[str, Any]:
    command = [
        sys.executable,
        str(verifier),
        "--pool",
        str(pool),
        "--expected-node",
        str(expected_node),
        "--output",
        str(output),
    ]
    result = command_output(command, timeout=180)
    result["result"] = json.loads(output.read_text(encoding="utf-8")) if output.is_file() else None
    return result


def copy_production_evidence(run_root: Path, destination: Path) -> None:
    for source in sorted(run_root.rglob("*")):
        relative = source.relative_to(run_root)
        if relative == Path("server/lifecycle.pool"):
            continue
        target = destination / relative
        if source.is_symlink():
            raise ValidationError(f"unexpected symlink in generator output: {source}")
        if source.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        elif source.is_file():
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, target)


def cleanup_owned_run(run_root: Path, marker: Path, token: str) -> None:
    ownership = json.loads(marker.read_text(encoding="utf-8"))
    if ownership.get("token") != token or ownership.get("run_root") != str(run_root):
        raise ValidationError("owned-run marker does not authorize cleanup")
    if not run_root.is_dir() or run_root.is_symlink():
        raise ValidationError("owned run root is not a real directory")
    shutil.rmtree(run_root)
    if run_root.exists():
        raise ValidationError("owned run root remains after cleanup")


def write_sha256s(bundle: Path) -> None:
    lines = []
    for path in sorted(bundle.rglob("*")):
        if path.is_file() and path.name != "SHA256SUMS":
            lines.append(f"{sha256_file(path)}  {path.relative_to(bundle)}")
    sums = bundle / "SHA256SUMS"
    sums.write_text("\n".join(lines) + "\n", encoding="utf-8")
    for line in lines:
        expected, relative = line.split("  ", 1)
        if sha256_file(bundle / relative) != expected:
            raise ValidationError(f"bundle hash verification failed: {relative}")


def run_validation(args: argparse.Namespace) -> dict[str, Any]:
    run_root, bundle, allowed_root = validate_paths(
        args.claim, Path(args.run_root), Path(args.bundle_dir), Path(args.allowed_root)
    )
    generator = Path(args.generator).resolve(strict=True)
    if not generator.is_file():
        raise ValidationError(f"generator is not a file: {generator}")
    verifier = Path(args.placement_verifier).resolve(strict=True) if args.placement_verifier else None
    if args.claim == "cxl-numa-samehost" and verifier is None:
        raise ValidationError("CXL-NUMA validation requires --placement-verifier")
    if args.claim == "native-riscv64" and args.memory_node is not None:
        raise ValidationError("native RISC-V compatibility run must not claim NUMA placement")

    token = uuid.uuid4().hex
    bundle.mkdir(parents=True)
    marker = bundle / "ownership.json"
    write_json(
        marker,
        {
            "schema_version": "legofs.lifecycle.validation-ownership.v1",
            "token": token,
            "run_root": str(run_root),
            "bundle": str(bundle),
        },
    )
    include_numa = args.claim == "cxl-numa-samehost"
    before_host = host_snapshot(run_root.parent, allowed_root, include_numa)
    validate_host(
        claim=args.claim,
        snapshot=before_host,
        expected_arch=args.expected_arch,
        cpu_node=args.cpu_node,
        memory_node=args.memory_node,
    )
    before_ras = ras_snapshot()
    write_json(bundle / "host-before.json", before_host)
    write_json(bundle / "ras-before.json", before_ras)

    command = generator_command(generator, run_root, args.cpu_node, args.memory_node)
    generator_result = command_output(command, timeout=args.timeout)
    (bundle / "generator.stdout").write_text(generator_result["stdout"], encoding="utf-8")
    (bundle / "generator.stderr").write_text(generator_result["stderr"], encoding="utf-8")
    write_json(bundle / "generator-command.json", {"command": command, "rc": generator_result["rc"]})
    if generator_result["rc"] != 0:
        raise ValidationError(f"lifecycle generator failed rc={generator_result['rc']}")

    summary_path = run_root / "generator-summary.json"
    trace_path = run_root / "trace.jsonl"
    pool_path = run_root / "server/lifecycle.pool"
    if not summary_path.is_file() or not trace_path.is_file() or not pool_path.is_file():
        raise ValidationError("generator output is incomplete")
    if pool_path.stat().st_size != POOL_BYTES:
        raise ValidationError(f"lifecycle pool size is {pool_path.stat().st_size}, expected {POOL_BYTES}")
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    validate_generator_summary(summary)
    validate_case_contract(summary.get("cases"), run_root)
    validate_concurrency_witnesses(summary, run_root)

    placement: dict[str, Any] | None = None
    negative_placement: dict[str, Any] | None = None
    if verifier is not None:
        placement = run_placement(
            verifier, pool_path, args.memory_node, bundle / "pool-placement.json"
        )
        if placement["rc"] != 0 or not placement["result"] or not placement["result"].get("accepted"):
            raise ValidationError("expected-node lifecycle pool placement was rejected")
        live_extents = summary["final_audit"]["backend_live_extents"]
        if placement["result"].get("data_resident_pages", 0) < live_extents:
            raise ValidationError("resident lifecycle data pages do not cover all live extents")
        if args.wrong_node is None or args.wrong_node == args.memory_node:
            raise ValidationError("CXL-NUMA validation requires a distinct --wrong-node")
        negative_placement = run_placement(
            verifier, pool_path, args.wrong_node, bundle / "pool-placement-negative.json"
        )
        if (
            negative_placement["rc"] != 2
            or not negative_placement["result"]
            or negative_placement["result"].get("accepted")
        ):
            raise ValidationError("wrong-node negative control did not reject with exact status 2")
        write_json(
            bundle / "placement-commands.json",
            {
                "positive": {key: value for key, value in placement.items() if key != "result"},
                "negative": {
                    key: value for key, value in negative_placement.items() if key != "result"
                },
            },
        )

    after_ras = ras_snapshot()
    after_host = host_snapshot(run_root.parent, allowed_root, include_numa)
    delta = ras_delta(before_ras, after_ras)
    write_json(bundle / "ras-after.json", after_ras)
    write_json(bundle / "ras-delta.json", delta)
    write_json(bundle / "host-after.json", after_host)
    if not delta["accepted"]:
        raise ValidationError("new RAS/EDAC evidence appeared during the validation")

    production = bundle / "production"
    production.mkdir()
    copy_production_evidence(run_root, production)
    binary_info = required_command(["file", str(generator)])["stdout"].strip()
    result: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "verdict": "accepted",
        "claim": args.claim,
        "source_commit": args.source_commit,
        "source_archive_sha256": args.source_archive_sha256,
        "generator": str(generator),
        "generator_sha256": sha256_file(generator),
        "generator_file_identity": binary_info,
        "command": command,
        "generator_summary": summary,
        "generator_summary_sha256": sha256_file(summary_path),
        "trace_sha256": sha256_file(trace_path),
        "pool_size": pool_path.stat().st_size,
        "pool_persisted_in_bundle": False,
        "memory_node": args.memory_node,
        "cpu_node": args.cpu_node,
        "placement": placement["result"] if placement else None,
        "negative_placement": negative_placement["result"] if negative_placement else None,
        "ras_delta": delta,
        "started_host": before_host,
        "finished_host": after_host,
        "cleanup": {"run_root": str(run_root), "absent": False},
    }
    cleanup_owned_run(run_root, marker, token)
    result["cleanup"]["absent"] = not run_root.exists()
    write_json(bundle / "result.json", result)
    boundary = (
        "VOLATILE_CXL_NUMA_SAMEHOST_DIRECT_LIFECYCLE\n"
        if args.claim == "cxl-numa-samehost"
        else "NATIVE_RISCV64_FILE_BACKED_LIFECYCLE_COMPATIBILITY\n"
    )
    boundary += (
        "No persistent CXL/DAX, cross-host shared region, hardware mapping revoke, "
        "safe cross-owner reuse, default POSIX cutover, IO500, or performance claim.\n"
    )
    (bundle / "claim-boundary.txt").write_text(boundary, encoding="utf-8")
    write_sha256s(bundle)
    return result


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--claim", choices=("cxl-numa-samehost", "native-riscv64"), required=True)
    parser.add_argument("--generator", required=True)
    parser.add_argument("--placement-verifier")
    parser.add_argument("--run-root", required=True)
    parser.add_argument("--bundle-dir", required=True)
    parser.add_argument("--allowed-root", required=True)
    parser.add_argument("--expected-arch", required=True)
    parser.add_argument("--source-commit", required=True)
    parser.add_argument("--source-archive-sha256", required=True)
    parser.add_argument("--cpu-node", type=int)
    parser.add_argument("--memory-node", type=int)
    parser.add_argument("--wrong-node", type=int)
    parser.add_argument("--timeout", type=int, default=180)
    args = parser.parse_args(argv)
    if args.timeout < 1:
        raise ValidationError("--timeout must be positive")
    if not re.fullmatch(r"[0-9a-f]{7,64}", args.source_commit):
        raise ValidationError("--source-commit is not a hexadecimal commit identity")
    if not re.fullmatch(r"[0-9a-f]{64}", args.source_archive_sha256):
        raise ValidationError("--source-archive-sha256 is not SHA-256")
    for value in (args.cpu_node, args.memory_node, args.wrong_node):
        if value is not None and value < 0:
            raise ValidationError("NUMA node IDs must be non-negative")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    bundle = Path(args.bundle_dir).resolve(strict=False)
    try:
        result = run_validation(args)
    except Exception as error:
        if bundle.is_dir():
            write_json(
                bundle / "failure.json",
                {
                    "schema_version": SCHEMA_VERSION,
                    "verdict": "rejected",
                    "error": str(error),
                    "failed_at": utc_now(),
                },
            )
        print(f"ERROR: {error}", file=sys.stderr)
        return 2
    print(json.dumps({"verdict": result["verdict"], "claim": result["claim"]}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
