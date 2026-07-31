#!/usr/bin/env python3
"""Run production multi-client histories through the real Elle checker."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess


def run(command: list[str], *, cwd: Path | None = None) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        command,
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )


def write_process_result(
    root: Path, prefix: str, result: subprocess.CompletedProcess[bytes]
) -> None:
    root.mkdir(parents=True, exist_ok=True)
    (root / f"{prefix}.stdout").write_bytes(result.stdout)
    (root / f"{prefix}.stderr").write_bytes(result.stderr)
    (root / f"{prefix}.rc").write_text(f"{result.returncode}\n", encoding="ascii")


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def checker_verdict(
    result: subprocess.CompletedProcess[bytes], *, expected_valid: bool
) -> None:
    marker = b"valid?=true" if expected_valid else b"valid?=false"
    if marker not in result.stdout:
        raise RuntimeError(
            f"checker did not report {marker.decode()}:\n"
            f"stdout={result.stdout.decode(errors='replace')}\n"
            f"stderr={result.stderr.decode(errors='replace')}"
        )
    if expected_valid and result.returncode != 0:
        raise RuntimeError(f"valid history checker rc={result.returncode}")
    if not expected_valid and result.returncode != 1:
        raise RuntimeError(
            f"invalid history checker rc={result.returncode}; expected semantic rejection rc=1"
        )


def copy_checker_identity(checker: Path, output: Path) -> dict[str, str]:
    sources = {
        "deps.edn": checker / "deps.edn",
        "jepsen_checker.clj": checker / "src" / "badfs" / "jepsen_checker.clj",
    }
    identity = output / "checker-identity"
    identity.mkdir(parents=True)
    hashes: dict[str, str] = {}
    for name, source in sources.items():
        if not source.is_file():
            raise RuntimeError(f"missing real checker source: {source}")
        destination = identity / name
        shutil.copyfile(source, destination)
        hashes[name] = sha256(destination)
    (identity / "identity.json").write_text(
        json.dumps(
            {
                "adapter": "tools/badfs-jepsen-checker",
                "source_path": str(checker),
                "hashes": hashes,
            },
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    return hashes


def source_identity(
    repo: Path,
    supplied_head: str | None,
    supplied_identity_file: Path | None,
) -> tuple[str, str, str, str | None]:
    if supplied_head is not None and supplied_identity_file is not None:
        raise RuntimeError("--source-head and --source-identity-file are mutually exclusive")
    if supplied_identity_file is not None:
        path = supplied_identity_file.resolve()
        if not path.is_file():
            raise RuntimeError(f"missing supplied source identity: {path}")
        raw = path.read_bytes()
        try:
            identity = json.loads(raw)
        except json.JSONDecodeError as error:
            raise RuntimeError(f"malformed supplied source identity: {error}") from error
        if not isinstance(identity, dict):
            raise RuntimeError("supplied source identity must be a JSON object")
        head = identity.get(
            "feature_commit",
            identity.get("commit", identity.get("baseline_commit")),
        )
        if not isinstance(head, str) or re.fullmatch(r"[0-9a-f]{40}", head) is None:
            raise RuntimeError("supplied source identity has no full lowercase commit")
        return (
            head,
            "provided_identity_file",
            json.dumps(identity, indent=2, sort_keys=True) + "\n",
            hashlib.sha256(raw).hexdigest(),
        )
    if supplied_head is not None:
        if re.fullmatch(r"[0-9a-f]{40}", supplied_head) is None:
            raise RuntimeError("--source-head must be a full lowercase 40-hex commit")
        return (
            supplied_head,
            "provided_export_commit",
            "EXPORTED_COMMIT_TREE (identity supplied by runner invocation)\n",
            None,
        )
    head = run(["git", "rev-parse", "HEAD"], cwd=repo)
    status = run(["git", "status", "--short"], cwd=repo)
    if head.returncode != 0 or status.returncode != 0:
        raise RuntimeError("source tree has no git identity; pass --source-head")
    return (
        head.stdout.decode().strip(),
        "git_worktree",
        status.stdout.decode(),
        None,
    )


CASE_CONTRACT = {
    "disjoint-direct": "observe_stale_disjoint_value_after_both_writes",
    "overlap-conflict": "observe_rejected_writer",
    "publication-visibility": "retain_old_value_after_completed_publish",
    "rename-stable-id": "lose_data_after_rename",
    "truncate-invalidates": "expose_retired_data_after_truncate",
    "unlink-invalidates": "expose_data_after_unlink",
    "lost-publish-reply": "mark_recovered_publish_definitely_failed",
}


def validate_case_contract(cases: object, production: Path) -> None:
    if not isinstance(cases, list) or len(cases) != len(CASE_CONTRACT):
        raise RuntimeError("generator checker case contract drifted")
    observed = {}
    history_hashes = []
    for case in cases:
        if not isinstance(case, dict) or set(case) != {
            "name",
            "positive_history",
            "negative_history",
            "negative_mutation",
        }:
            raise RuntimeError("generator checker case contract drifted")
        name = case.get("name")
        if name not in CASE_CONTRACT or name in observed:
            raise RuntimeError("generator checker case contract drifted")
        expected = {
            "name": name,
            "positive_history": f"histories/positive/{name}.edn",
            "negative_history": f"histories/negative/{name}.edn",
            "negative_mutation": CASE_CONTRACT[name],
        }
        if case != expected:
            raise RuntimeError("generator checker case contract drifted")
        observed[name] = case
        for field in ("positive_history", "negative_history"):
            history = production / case[field]
            if not history.is_file() or history.is_symlink():
                raise RuntimeError("generator checker history is missing or unsafe")
            history_hashes.append(sha256(history))
    if set(observed) != set(CASE_CONTRACT) or len(set(history_hashes)) != 14:
        raise RuntimeError("generator checker histories are not seven independent pairs")


PAYLOAD_RANGES = {
    "disjoint-r0": (101, 0, 4),
    "disjoint-r1": (101, 4, 4),
    "overlap-r0": (102, 0, 4),
    "visibility-r0": (103, 0, 4),
    "rename-r0": (104, 0, 4),
    "truncate-r0": (105, 0, 4),
    "unlink-r0": (106, 0, 4),
    "unlink-r1": (106, 4, 4),
    "lost-reply-r0": (107, 0, 4),
}


class _EdnParser:
    """Parse the deliberately small EDN subset emitted by the generator."""

    def __init__(self, text: str):
        self.text = text
        self.offset = 0

    def parse(self) -> object:
        value = self._value()
        self._space()
        if self.offset != len(self.text):
            raise ValueError("trailing EDN input")
        return value

    def _space(self) -> None:
        while self.offset < len(self.text) and (
            self.text[self.offset].isspace() or self.text[self.offset] == ","
        ):
            self.offset += 1

    def _value(self) -> object:
        self._space()
        if self.offset >= len(self.text):
            raise ValueError("unexpected end of EDN input")
        token = self.text[self.offset]
        if token == "[":
            return self._sequence("[", "]")
        if token == "{":
            items = self._sequence("{", "}")
            if len(items) % 2:
                raise ValueError("EDN map has an odd number of forms")
            result = {}
            for index in range(0, len(items), 2):
                key = items[index]
                if not isinstance(key, str) or not key.startswith(":") or key in result:
                    raise ValueError("EDN map key is invalid or duplicated")
                result[key] = items[index + 1]
            return result
        if token == '"':
            value, length = json.JSONDecoder().raw_decode(self.text[self.offset :])
            if not isinstance(value, str):
                raise ValueError("EDN string token is invalid")
            self.offset += length
            return value
        if token == ":":
            match = re.match(r":[A-Za-z0-9_.?!+*/<>=-]+", self.text[self.offset :])
            if match is None:
                raise ValueError("EDN keyword token is invalid")
            self.offset += len(match.group(0))
            return match.group(0)
        match = re.match(r"[^\s,\[\]{}]+", self.text[self.offset :])
        if match is None:
            raise ValueError("EDN token is invalid")
        self.offset += len(match.group(0))
        scalar = match.group(0)
        if scalar == "nil":
            return None
        if scalar == "true":
            return True
        if scalar == "false":
            return False
        if re.fullmatch(r"-?(0|[1-9][0-9]*)", scalar):
            return int(scalar)
        raise ValueError(f"unsupported EDN scalar: {scalar}")

    def _sequence(self, opening: str, closing: str) -> list[object]:
        if self.text[self.offset] != opening:
            raise AssertionError("parser delimiter mismatch")
        self.offset += 1
        result = []
        while True:
            self._space()
            if self.offset >= len(self.text):
                raise ValueError("unterminated EDN collection")
            if self.text[self.offset] == closing:
                self.offset += 1
                return result
            result.append(self._value())


def parse_history(path: Path) -> tuple[tuple[object, ...], ...]:
    try:
        raw = _EdnParser(path.read_text(encoding="utf-8")).parse()
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as error:
        raise RuntimeError(f"malformed checker history {path.name}: {error}") from error
    if not isinstance(raw, list) or not raw:
        raise RuntimeError(f"checker history {path.name} is not a non-empty EDN vector")
    operations = []
    for entry in raw:
        if not isinstance(entry, dict) or set(entry) != {
            ":type",
            ":process",
            ":f",
            ":value",
        }:
            raise RuntimeError(f"checker history {path.name} operation schema drifted")
        kind = entry[":type"]
        process = entry[":process"]
        value = entry[":value"]
        if (
            kind not in {":invoke", ":ok", ":fail"}
            or type(process) is not int
            or process not in {0, 1}
            or entry[":f"] != ":txn"
            or not isinstance(value, list)
            or not value
        ):
            raise RuntimeError(f"checker history {path.name} operation value drifted")
        mops = []
        for mop in value:
            if (
                not isinstance(mop, list)
                or len(mop) != 3
                or mop[0] not in {":r", ":w"}
                or not isinstance(mop[1], str)
                or not mop[1].startswith(":")
                or not (
                    mop[2] is None
                    or type(mop[2]) is bool
                    or isinstance(mop[2], str)
                )
            ):
                raise RuntimeError(f"checker history {path.name} mop schema drifted")
            mops.append((mop[0][1:], mop[1][1:], mop[2]))
        operations.append((kind[1:], process, tuple(mops)))
    return tuple(operations)


def _approved_histories(summary: dict) -> dict[str, tuple[tuple[object, ...], ...]]:
    def op(kind: str, process: int, *mops: tuple[object, ...]) -> tuple[object, ...]:
        return kind, process, tuple(mops)

    def rw(kind: str, key: str, value: object) -> tuple[object, ...]:
        return kind, key, value

    overlap = next(
        (
            witness
            for witness in summary.get("concurrency_witnesses", [])
            if witness.get("case") == "overlap-conflict"
        ),
        None,
    )
    if not isinstance(overlap, dict):
        raise RuntimeError("checker histories lack overlap production identity")
    winner = overlap.get("winner_process")
    loser = overlap.get("loser_process")
    if type(winner) is not int or type(loser) is not int or {winner, loser} != {0, 1}:
        raise RuntimeError("checker histories lack overlap winner identity")
    winner_value = "o111" if winner == 0 else "o222"
    loser_value = "o111" if loser == 0 else "o222"
    return {
        "disjoint-direct": (
            op("invoke", 0, rw("w", "disjoint-r0", "d000")),
            op("ok", 0, rw("w", "disjoint-r0", "d000")),
            op("invoke", 1, rw("w", "disjoint-r1", "e000")),
            op("ok", 1, rw("w", "disjoint-r1", "e000")),
            op("invoke", 0, rw("w", "disjoint-r0", "d111")),
            op("invoke", 1, rw("w", "disjoint-r1", "e222")),
            op("ok", 1, rw("w", "disjoint-r1", "e222")),
            op("ok", 0, rw("w", "disjoint-r0", "d111")),
            op("invoke", 1, rw("r", "disjoint-r0", None), rw("r", "disjoint-r1", None)),
            op("ok", 1, rw("r", "disjoint-r0", "d111"), rw("r", "disjoint-r1", "e222")),
        ),
        "overlap-conflict": (
            op("invoke", 0, rw("w", "overlap-r0", "o000")),
            op("ok", 0, rw("w", "overlap-r0", "o000")),
            op("invoke", 0, rw("w", "overlap-r0", "o111")),
            op("invoke", 1, rw("w", "overlap-r0", "o222")),
            op("fail", loser, rw("w", "overlap-r0", loser_value)),
            op("ok", winner, rw("w", "overlap-r0", winner_value)),
            op("invoke", loser, rw("r", "overlap-r0", None)),
            op("ok", loser, rw("r", "overlap-r0", winner_value)),
        ),
        "publication-visibility": (
            op("invoke", 0, rw("w", "visibility-r0", "v000")),
            op("ok", 0, rw("w", "visibility-r0", "v000")),
            op("invoke", 0, rw("w", "visibility-r0", "v111")),
            op("invoke", 1, rw("r", "visibility-r0", None)),
            op("ok", 1, rw("r", "visibility-r0", "v000")),
            op("ok", 0, rw("w", "visibility-r0", "v111")),
            op("invoke", 1, rw("r", "visibility-r0", None)),
            op("ok", 1, rw("r", "visibility-r0", "v111")),
        ),
        "rename-stable-id": (
            op("invoke", 0, rw("w", "rename-name", "rename-before"), rw("w", "rename-r0", ":absent")),
            op("ok", 0, rw("w", "rename-name", "rename-before"), rw("w", "rename-r0", ":absent")),
            op("invoke", 0, rw("w", "rename-r0", "n000")),
            op("ok", 0, rw("w", "rename-r0", "n000")),
            op("invoke", 1, rw("r", "rename-name", None), rw("w", "rename-name", "rename-after")),
            op("ok", 1, rw("r", "rename-name", "rename-before"), rw("w", "rename-name", "rename-after")),
            op("invoke", 0, rw("r", "rename-name", None), rw("r", "rename-r0", None)),
            op("ok", 0, rw("r", "rename-name", "rename-after"), rw("r", "rename-r0", "n000")),
        ),
        "truncate-invalidates": (
            op("invoke", 0, rw("w", "truncate-r0", "t000")),
            op("ok", 0, rw("w", "truncate-r0", "t000")),
            op("invoke", 0, rw("w", "truncate-r0", "t111")),
            op("invoke", 1, rw("w", "truncate-r0", ":absent")),
            op("ok", 1, rw("w", "truncate-r0", ":absent")),
            op("fail", 0, rw("w", "truncate-r0", "t111")),
            op("invoke", 0, rw("r", "truncate-r0", None)),
            op("ok", 0, rw("r", "truncate-r0", ":absent")),
        ),
        "unlink-invalidates": (
            op("invoke", 0, rw("w", "unlink-exists", True)),
            op("ok", 0, rw("w", "unlink-exists", True)),
            op("invoke", 0, rw("w", "unlink-r0", "u000")),
            op("ok", 0, rw("w", "unlink-r0", "u000")),
            op("invoke", 1, rw("w", "unlink-r1", "u001")),
            op("ok", 1, rw("w", "unlink-r1", "u001")),
            op("invoke", 0, rw("w", "unlink-r0", "u111")),
            op("invoke", 1, rw("w", "unlink-exists", False), rw("w", "unlink-r0", ":absent"), rw("w", "unlink-r1", ":absent")),
            op("ok", 1, rw("w", "unlink-exists", False), rw("w", "unlink-r0", ":absent"), rw("w", "unlink-r1", ":absent")),
            op("fail", 0, rw("w", "unlink-r0", "u111")),
            op("invoke", 0, rw("r", "unlink-exists", None), rw("r", "unlink-r0", None), rw("r", "unlink-r1", None)),
            op("ok", 0, rw("r", "unlink-exists", False), rw("r", "unlink-r0", ":absent"), rw("r", "unlink-r1", ":absent")),
        ),
        "lost-publish-reply": (
            op("invoke", 0, rw("w", "lost-reply-r0", "l000")),
            op("ok", 0, rw("w", "lost-reply-r0", "l000")),
            op("invoke", 0, rw("w", "lost-reply-r0", "l111")),
            op("ok", 0, rw("w", "lost-reply-r0", "l111")),
            op("invoke", 1, rw("r", "lost-reply-r0", None)),
            op("ok", 1, rw("r", "lost-reply-r0", "l111")),
        ),
    }


def _negative_history(name: str, positive: tuple[tuple[object, ...], ...]) -> tuple[tuple[object, ...], ...]:
    negative = list(positive)

    def replace_mop(operation_index: int, mop_index: int, value: object) -> None:
        kind, process, mops = negative[operation_index]
        changed = list(mops)
        mop_kind, key, _old = changed[mop_index]
        changed[mop_index] = mop_kind, key, value
        negative[operation_index] = kind, process, tuple(changed)

    if name == "disjoint-direct":
        replace_mop(-1, 1, "e000")
    elif name == "overlap-conflict":
        loser_value = positive[4][2][0][2]
        replace_mop(-1, 0, loser_value)
    elif name == "publication-visibility":
        replace_mop(-1, 0, "v000")
    elif name == "rename-stable-id":
        replace_mop(-1, 1, ":absent")
    elif name == "truncate-invalidates":
        replace_mop(-1, 0, "t000")
    elif name == "unlink-invalidates":
        replace_mop(-1, 2, "u001")
    elif name == "lost-publish-reply":
        kind, process, mops = negative[3]
        if kind != "ok":
            raise AssertionError("lost-reply mutation target drifted")
        negative[3] = "fail", process, mops
    else:
        raise AssertionError(f"unknown checker case {name}")
    return tuple(negative)


def _fnv1a(data: str) -> int:
    checksum = 0xCBF29CE484222325
    for byte in data.encode("utf-8"):
        checksum = ((checksum ^ byte) * 0x100000001B3) & ((1 << 64) - 1)
    return checksum


def _jsonl(path: Path, description: str) -> list[dict]:
    if not path.is_file() or path.is_symlink():
        raise RuntimeError(f"{description} is missing or unsafe")
    events = []
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            event = json.loads(line)
            if not isinstance(event, dict):
                raise ValueError("event is not an object")
            events.append(event)
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as error:
        raise RuntimeError(f"malformed {description}: {error}") from error
    return events


WRITE_STAGE_NAMES = (
    "reserve",
    "prepare",
    "grant_direct",
    "store_direct",
    "persist",
    "commit",
    "publish",
)


def validate_write_chain(
    lifecycle: list[dict],
    op_id: int,
    owner: int,
    description: str,
    *,
    expected_checksum: str | None = None,
) -> dict:
    matches = {
        name: [
            event
            for event in lifecycle
            if event.get("event") == name and event.get("op_id") == op_id
        ]
        for name in WRITE_STAGE_NAMES
    }
    if any(len(matches[name]) != 1 for name in WRITE_STAGE_NAMES):
        raise RuntimeError(f"{description} direct completion chain drifted")
    chain = [matches[name][0] for name in WRITE_STAGE_NAMES]
    reserve = chain[0]
    file_id = reserve.get("file_id")
    logical_range = reserve.get("logical_range")
    extent_id = reserve.get("extent_id")
    extent_generation = reserve.get("extent_generation")
    sequences = [event.get("seq") for event in chain]
    if (
        type(op_id) is not int
        or op_id <= 0
        or type(owner) is not int
        or owner <= 0
        or type(file_id) is not int
        or file_id <= 0
        or not isinstance(logical_range, str)
        or re.fullmatch(r"(0|[1-9][0-9]*):([1-9][0-9]*)", logical_range) is None
        or type(extent_id) is not int
        or extent_id <= 0
        or type(extent_generation) is not int
        or extent_generation <= 0
        or any(type(sequence) is not int or sequence <= 0 for sequence in sequences)
        or any(left >= right for left, right in zip(sequences, sequences[1:]))
    ):
        raise RuntimeError(f"{description} direct completion chain drifted")
    expected_results = ("pending",) * 6 + ("success",)
    for index, event in enumerate(chain):
        if (
            type(event.get("op_id")) is not int
            or event["op_id"] != op_id
            or type(event.get("owner")) is not int
            or event["owner"] != (0 if index == len(chain) - 1 else owner)
            or type(event.get("file_id")) is not int
            or event["file_id"] != file_id
            or event.get("logical_range") != logical_range
            or type(event.get("extent_id")) is not int
            or event["extent_id"] != extent_id
            or type(event.get("extent_generation")) is not int
            or event["extent_generation"] != extent_generation
            or type(event.get("layout_epoch")) is not int
            or event["layout_epoch"] <= 0
            or event.get("result") != expected_results[index]
            or event.get("error") != ""
        ):
            raise RuntimeError(f"{description} direct completion chain drifted")
    candidate_layout_epoch = reserve["layout_epoch"]
    published_layout_epoch = chain[-1]["layout_epoch"]
    if (
        any(event["layout_epoch"] != candidate_layout_epoch for event in chain[:-1])
        or published_layout_epoch <= candidate_layout_epoch
    ):
        raise RuntimeError(f"{description} direct completion layout epoch drifted")
    if expected_checksum is not None:
        if re.fullmatch(r"[0-9a-f]{16}", expected_checksum) is None:
            raise RuntimeError(f"{description} direct completion checksum drifted")
        for name in ("store_direct", "persist", "commit", "publish"):
            if matches[name][0].get("checksum") != expected_checksum:
                raise RuntimeError(f"{description} direct completion checksum drifted")
        for name in ("reserve", "prepare", "grant_direct"):
            if matches[name][0].get("checksum") != "0000000000000000":
                raise RuntimeError(f"{description} direct completion checksum drifted")
    return {
        "op_id": op_id,
        "file_id": file_id,
        "logical_range": logical_range,
        "extent_id": extent_id,
        "extent_generation": extent_generation,
        "published_layout_epoch": published_layout_epoch,
        "persist": matches["persist"][0],
        "publish": matches["publish"][0],
    }


def validate_history_production_contract(summary: dict, production: Path) -> None:
    cases = summary.get("cases")
    owners = summary.get("owners")
    if owners != {"0": 10_001, "1": 20_002}:
        raise RuntimeError("checker actor-to-production owner identity drifted")
    approved = _approved_histories(summary)
    parsed = {}
    for case in cases:
        name = case["name"]
        positive = parse_history(production / case["positive_history"])
        negative = parse_history(production / case["negative_history"])
        if positive != approved[name] or negative != _negative_history(name, positive):
            raise RuntimeError(f"checker history semantic contract drifted for {name}")
        parsed[name] = positive

    lifecycle = _jsonl(production / "trace.jsonl", "production lifecycle trace")
    persist_events = [event for event in lifecycle if event.get("event") == "persist"]
    persisted = []
    for event in persist_events:
        logical_range = event.get("logical_range")
        if not isinstance(logical_range, str) or re.fullmatch(r"[0-9]+:[1-9][0-9]*", logical_range) is None:
            continue
        start, length = (int(part) for part in logical_range.split(":"))
        if (
            type(event.get("op_id")) is int
            and event["op_id"] > 0
            and type(event.get("owner")) is int
            and type(event.get("file_id")) is int
            and event["file_id"] > 0
            and type(event.get("extent_id")) is int
            and event["extent_id"] > 0
            and type(event.get("extent_generation")) is int
            and event["extent_generation"] > 0
            and type(event.get("layout_epoch")) is int
            and event["layout_epoch"] > 0
            and isinstance(event.get("checksum"), str)
        ):
            persisted.append((event, start, length))
    if len(persisted) != len(persist_events):
        raise RuntimeError("production persist identity is malformed")

    unused_persists = list(persisted)
    unused_publishes = [
        event for event in lifecycle if event.get("event") == "publish"
    ]
    expected_reads = []
    published_identities = set()
    write_op_ids = set()
    for name, history in parsed.items():
        for kind, process, mops in history:
            for mop_kind, key, value in mops:
                payload_range = PAYLOAD_RANGES.get(key)
                if payload_range is None:
                    continue
                file_id, start, length = payload_range
                if kind == "ok" and mop_kind == "w" and isinstance(value, str) and not value.startswith(":"):
                    checksum = f"{_fnv1a(value):016x}"
                    matches = [
                        event
                        for event, event_start, event_length in unused_persists
                        if event.get("file_id") == file_id
                        and (event_start, event_length) == (start, length)
                        and event.get("owner") == owners[str(process)]
                        and event.get("checksum") == checksum
                    ]
                    if len(matches) != 1:
                        raise RuntimeError(f"checker write is not uniquely bound to production for {name}/{key}/{value}")
                    persisted_event = matches[0]
                    chain = validate_write_chain(
                        lifecycle,
                        persisted_event["op_id"],
                        owners[str(process)],
                        f"checker write {name}/{key}/{value}",
                        expected_checksum=checksum,
                    )
                    if chain["persist"] is not persisted_event:
                        raise RuntimeError(
                            f"checker write persist identity drifted for {name}/{key}/{value}"
                        )
                    publish_event = chain["publish"]
                    matching_publish = next(
                        (
                            event
                            for event in unused_publishes
                            if event is publish_event
                        ),
                        None,
                    )
                    if matching_publish is None:
                        raise RuntimeError(
                            f"checker write publish is duplicated for {name}/{key}/{value}"
                        )
                    unused_persists.remove(
                        next(entry for entry in unused_persists if entry[0] is persisted_event)
                    )
                    unused_publishes.remove(matching_publish)
                    if persisted_event["op_id"] in write_op_ids:
                        raise RuntimeError("checker successful write operation ID was reused")
                    write_op_ids.add(persisted_event["op_id"])
                    published_identities.add(
                        (
                            persisted_event["op_id"],
                            file_id,
                            start,
                            length,
                            persisted_event["extent_id"],
                            persisted_event["extent_generation"],
                            checksum,
                            chain["published_layout_epoch"],
                        )
                    )
                if kind == "ok" and mop_kind == "r":
                    expected_reads.append((name, process, key, value, file_id, start, length))

    if (
        len(write_op_ids) != 14
        or len(published_identities) != 14
        or unused_persists
        or unused_publishes
    ):
        raise RuntimeError(
            "production write chains are not exhausted by fourteen approved writes"
        )

    if summary.get("direct_read_mode") is True:
        if summary.get("direct_read_trace") != "direct-read-trace.jsonl":
            raise RuntimeError("direct-read summary trace identity drifted")
        direct = _jsonl(production / "direct-read-trace.jsonl", "production direct-read trace")
        groups = {}
        absent = []
        for position, event in enumerate(direct):
            if event.get("event") == "acquire_absent":
                if (
                    type(event.get("process")) is not int
                    or event["process"] not in {0, 1}
                    or type(event.get("owner")) is not int
                    or event["owner"] <= 0
                    or type(event.get("file_id")) is not int
                    or event["file_id"] <= 0
                    or type(event.get("range_offset")) is not int
                    or event["range_offset"] < 0
                    or type(event.get("range_length")) is not int
                    or event["range_length"] <= 0
                    or event.get("path") != "direct_read"
                ):
                    raise RuntimeError("direct-read absent observation identity drifted")
                absent.append(event)
                continue
            lease = event.get("read_lease_id")
            if type(lease) is not int or lease <= 0:
                raise RuntimeError("direct-read production event has no lease identity")
            groups.setdefault(lease, []).append((position, event))
        grants = [event for event in lifecycle if event.get("event") == "grant_direct_read"]
        releases = [
            event for event in lifecycle if event.get("event") == "release_direct_read"
        ]
        if any(event.get("event") == "read" for event in lifecycle):
            raise RuntimeError("direct-read production trace contains a Blob read")
        successful = []
        for lease, entries in groups.items():
            events = [event for _position, event in entries]
            if [event.get("event") for event in events] != [
                "acquire", "validate", "mmap", "checksum", "unmap", "release"
            ]:
                raise RuntimeError("direct-read lease lifecycle drifted")
            anchor = events[0]
            identity_fields = (
                "process", "owner", "file_id", "range_offset", "range_length",
                "extent_id", "extent_generation", "layout_epoch", "checksum",
            )
            if (
                any(
                    type(event.get("read_lease_id")) is not int
                    or event["read_lease_id"] != lease
                    for event in events
                )
                or any(
                    type(event.get(field)) is not int
                    or event.get(field) != anchor.get(field)
                    for event in events
                    for field in identity_fields
                )
            ):
                raise RuntimeError("direct-read lease identity drifted")
            if (
                anchor["process"] not in {0, 1}
                or anchor["owner"] <= 0
                or anchor["file_id"] <= 0
                or anchor["range_offset"] < 0
                or anchor["range_length"] <= 0
                or anchor["extent_id"] <= 0
                or anchor["extent_generation"] <= 0
                or anchor["layout_epoch"] <= 0
                or anchor["checksum"] < 0
                or any(event.get("path") != "direct_read" for event in events)
                or any(
                    event.get("purpose") != "history_observation"
                    for event in events
                )
                or events[3].get("observed_checksum") != anchor["checksum"]
                or events[3].get("checksum_match") is not True
                or events[-1].get("completed") is not True
            ):
                raise RuntimeError("direct-read observation result drifted")
            def valid_read_transition(event: dict) -> bool:
                return (
                    type(event.get("op_id")) is int
                    and event["op_id"] > 0
                    and type(event.get("file_id")) is int
                    and event["file_id"] > 0
                    and type(event.get("extent_id")) is int
                    and event["extent_id"] > 0
                    and type(event.get("extent_generation")) is int
                    and event["extent_generation"] > 0
                    and type(event.get("layout_epoch")) is int
                    and event["layout_epoch"] > 0
                    and type(event.get("request_owner")) is int
                    and event["request_owner"] > 0
                    and type(event.get("read_lease_id")) is int
                    and event["read_lease_id"] > 0
                    and isinstance(event.get("checksum"), str)
                    and re.fullmatch(r"[0-9a-f]{16}", event["checksum"])
                    is not None
                )

            grant_matches = [
                grant
                for grant in grants
                if valid_read_transition(grant)
                and grant.get("read_lease_id") == lease
                and grant.get("request_owner") == anchor["owner"]
                and grant.get("file_id") == anchor["file_id"]
                and grant.get("logical_range") == f'{anchor.get("range_offset")}:{anchor.get("range_length")}'
                and grant.get("extent_id") == anchor.get("extent_id")
                and grant.get("extent_generation") == anchor["extent_generation"]
                and grant.get("checksum") == f'{anchor["checksum"]:016x}'
            ]
            if len(grant_matches) != 1:
                raise RuntimeError("direct-read observation is not bound to one production grant")
            release_matches = [
                release
                for release in releases
                if valid_read_transition(release)
                and release.get("read_lease_id") == lease
                and release.get("request_owner") == anchor["owner"]
                and release.get("file_id") == anchor["file_id"]
                and release.get("logical_range")
                == f'{anchor.get("range_offset")}:{anchor.get("range_length")}'
                and release.get("extent_id") == anchor.get("extent_id")
                and release.get("extent_generation") == anchor["extent_generation"]
                and release.get("checksum") == f'{anchor["checksum"]:016x}'
            ]
            if len(release_matches) != 1:
                raise RuntimeError(
                    "direct-read observation is not bound to one production release"
                )
            if grant_matches[0]["op_id"] != release_matches[0]["op_id"]:
                raise RuntimeError("direct-read grant/release operation identity drifted")
            if any(
                event["layout_epoch"] < anchor["layout_epoch"]
                for event in (grant_matches[0], release_matches[0])
            ):
                raise RuntimeError("direct-read grant/release layout epoch drifted")
            successful.append(
                {
                    "mapper": anchor,
                    "grant": grant_matches[0],
                    "release": release_matches[0],
                }
            )
        if len(grants) != len(successful) or len(releases) != len(successful):
            raise RuntimeError("production read leases are not exhausted by mapper trace")
        if summary.get("direct_read_observations") != len(successful) or summary.get("direct_read_releases") != len(successful):
            raise RuntimeError("direct-read summary count drifted from production observations")

        unused_successful = list(successful)
        unused_absent = list(absent)
        for name, process, key, value, file_id, start, length in expected_reads:
            owner = owners[str(process)]
            if value == ":absent":
                matches = [
                    event for event in unused_absent
                    if event.get("process") == process
                    and event.get("owner") == owner
                    and event.get("file_id") == file_id
                    and event.get("range_offset") == start
                    and event.get("range_length") == length
                ]
                if len(matches) != 1:
                    raise RuntimeError(f"checker absent read is not bound to production for {name}/{key}")
                unused_absent.remove(matches[0])
                continue
            checksum = _fnv1a(value)
            published_matches = [
                identity
                for identity in published_identities
                if identity[1] == file_id
                and identity[2] == start
                and identity[3] == length
                and identity[6] == f"{checksum:016x}"
            ]
            if len(published_matches) != 1:
                raise RuntimeError(
                    f"checker read has no unique published write for {name}/{key}/{value}"
                )
            published = published_matches[0]
            matches = [
                observation
                for observation in unused_successful
                if observation["mapper"].get("process") == process
                and observation["mapper"].get("owner") == owner
                and observation["mapper"].get("file_id") == file_id
                and observation["mapper"].get("range_offset") == start
                and observation["mapper"].get("range_length") == length
                and observation["mapper"].get("extent_id") == published[4]
                and observation["mapper"].get("extent_generation") == published[5]
                and observation["mapper"].get("checksum") == checksum
                and observation["mapper"].get("layout_epoch") == published[7]
                and observation["grant"].get("op_id") == published[0]
            ]
            if len(matches) != 1:
                raise RuntimeError(f"checker read is not bound to production generation for {name}/{key}/{value}")
            unused_successful.remove(matches[0])
        rename_range = PAYLOAD_RANGES["rename-r0"]
        rename_probe = [
            event
            for event in unused_absent
            if event.get("process") == 0
            and event.get("owner") == owners["0"]
            and event.get("file_id") == rename_range[0]
            and event.get("range_offset") == rename_range[1]
            and event.get("range_length") == rename_range[2]
        ]
        if len(rename_probe) != 1:
            raise RuntimeError("rename initial absence is not bound to production")
        unused_absent.remove(rename_probe[0])
        if unused_successful or unused_absent:
            raise RuntimeError("production direct-read observations are not exhausted by approved histories")
    else:
        unused_reads = [event for event in lifecycle if event.get("event") == "read"]
        for name, _process, key, value, file_id, start, length in expected_reads:
            if value == ":absent":
                continue
            checksum = f"{_fnv1a(value):016x}"
            published_matches = [
                identity
                for identity in published_identities
                if identity[1] == file_id
                and identity[2] == start
                and identity[3] == length
                and identity[6] == checksum
            ]
            if len(published_matches) != 1:
                raise RuntimeError(
                    f"checker read has no unique published write for {name}/{key}/{value}"
                )
            published = published_matches[0]
            matches = [
                event for event in unused_reads
                if type(event.get("op_id")) is int
                and event.get("op_id") == published[0]
                and type(event.get("file_id")) is int
                and event.get("file_id") == file_id
                and event.get("logical_range") == f"{start}:{length}"
                and event.get("checksum") == checksum
                and type(event.get("extent_id")) is int
                and event.get("extent_id") == published[4]
                and type(event.get("extent_generation")) is int
                and event.get("extent_generation") == published[5]
                and type(event.get("layout_epoch")) is int
                and event.get("layout_epoch") >= published[7]
            ]
            if len(matches) != 1:
                raise RuntimeError(f"checker read is not bound to production generation for {name}/{key}/{value}")
            unused_reads.remove(matches[0])
        if unused_reads:
            raise RuntimeError("production Blob reads are not exhausted by approved histories")


def validate_concurrency_witnesses(summary: dict, production: Path) -> None:
    def logical_range(event: dict) -> tuple[int, int]:
        encoded = event.get("logical_range")
        if not isinstance(encoded, str) or re.fullmatch(
            r"(0|[1-9][0-9]*):([1-9][0-9]*)", encoded
        ) is None:
            raise RuntimeError("lifecycle concurrency range is not canonical")
        start, length = (int(part) for part in encoded.split(":"))
        if start + length > 2**64:
            raise RuntimeError("lifecycle concurrency range exceeds u64")
        return start, length

    if summary.get("concurrency_schema_version") != "badfs.lifecycle.concurrency.v1":
        raise RuntimeError("generator concurrency schema drifted")
    witnesses = summary.get("concurrency_witnesses")
    if not isinstance(witnesses, list) or len(witnesses) != 2:
        raise RuntimeError("generator did not provide exactly two concurrency witnesses")
    by_case = {witness.get("case"): witness for witness in witnesses}
    if set(by_case) != {"disjoint-direct", "overlap-conflict"}:
        raise RuntimeError("generator concurrency witness case set drifted")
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
            or any(type(entry.get("op_id")) is not int or entry["op_id"] <= 0 for entry in participants)
            or len({entry["op_id"] for entry in participants}) != 2
        ):
            raise RuntimeError("generator concurrency participant identity drifted")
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
            raise RuntimeError("generator concurrency outcome identity drifted")
    participant_op_ids = [
        entry["op_id"]
        for witness in witnesses
        for entry in witness["participants"]
    ]
    if len(participant_op_ids) != 4 or len(set(participant_op_ids)) != 4:
        raise RuntimeError(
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
        raise RuntimeError("disjoint direct-write concurrency outcome drifted")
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
        raise RuntimeError("overlapping reserve concurrency outcome drifted")
    for entry in overlap_outcomes:
        expected_process = (
            overlap["winner_process"]
            if entry.get("status") == "pending"
            else overlap["loser_process"]
        )
        expected_error = "" if entry.get("status") == "pending" else "range_conflict"
        if entry.get("process") != expected_process or entry.get("error") != expected_error:
            raise RuntimeError("overlapping reserve winner/loser identity drifted")

    if summary.get("concurrency_trace") != "concurrency-trace.jsonl":
        raise RuntimeError("generator concurrency trace path drifted")
    trace_path = production / "concurrency-trace.jsonl"
    if not trace_path.is_file():
        raise RuntimeError("generator concurrency trace is missing")
    try:
        events = [json.loads(line) for line in trace_path.read_text(encoding="utf-8").splitlines()]
    except json.JSONDecodeError as error:
        raise RuntimeError(f"malformed generator concurrency trace: {error}") from error
    if (
        len(events) != 12
        or any(type(event.get("seq")) is not int for event in events)
        or [event.get("seq") for event in events] != list(range(1, 13))
    ):
        raise RuntimeError("generator concurrency trace sequence drifted")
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
            raise RuntimeError(f"incomplete concurrency trace group {case}/{phase}")
        if started[0].get("scope") != "tokio_client_rpc_future":
            raise RuntimeError(f"concurrency trace scope drifted for {case}/{phase}")
        if not (
            started[0]["seq"] < min(event["seq"] for event in pending)
            and max(event["seq"] for event in pending) < completed[0]["seq"]
        ):
            raise RuntimeError(f"concurrency pending/completion order drifted for {case}/{phase}")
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
            raise RuntimeError(f"concurrency trace identity/outcome drifted for {case}/{phase}")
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
            raise RuntimeError(f"concurrency trace identity/outcome drifted for {case}/{phase}")

    lifecycle_trace = production / "trace.jsonl"
    if not lifecycle_trace.is_file():
        raise RuntimeError("lifecycle trace for concurrency proof is missing")
    try:
        lifecycle_events = [
            json.loads(line)
            for line in lifecycle_trace.read_text(encoding="utf-8").splitlines()
        ]
    except json.JSONDecodeError as error:
        raise RuntimeError(f"malformed lifecycle concurrency trace: {error}") from error
    retries = [
        event
        for event in lifecycle_events
        if event.get("event") == "retry_status"
        and event.get("op_id") in set(participant_op_ids)
    ]
    if retries:
        raise RuntimeError(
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
            raise RuntimeError("disjoint lifecycle reserve identity drifted")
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
        or not (
            disjoint_ranges[0][0] + disjoint_ranges[0][1] <= disjoint_ranges[1][0]
            or disjoint_ranges[1][0] + disjoint_ranges[1][1] <= disjoint_ranges[0][0]
        )
    ):
        raise RuntimeError("disjoint lifecycle range contract drifted")
    for op_id, owner in disjoint_identity.items():
        validate_write_chain(lifecycle_events, op_id, owner, "disjoint")
    snapshots = []
    for event in lifecycle_events:
        snapshot = event.get("active_candidate_op_ids")
        if not isinstance(snapshot, list):
            continue
        if (
            any(type(op_id) is not int or op_id <= 0 for op_id in snapshot)
            or len(snapshot) != len(set(snapshot))
        ):
            raise RuntimeError("candidate concurrency snapshot is malformed")
        snapshots.append(set(snapshot))
    if not any(
        set(disjoint_identity).issubset(snapshot) for snapshot in disjoint_snapshots
    ):
        raise RuntimeError(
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
            or logical_range(winner_event) != logical_range(loser_event)
        ):
            raise RuntimeError("overlap lifecycle range contract drifted")
    winner_identity = overlap_participants[overlap["winner_process"]]
    loser_identity = overlap_participants[overlap["loser_process"]]
    if (
        len(winner_reserves) != 1
        or winner_reserves[0].get("owner") != winner_identity["owner"]
        or winner_reserves[0].get("result") != "pending"
        or len(loser_rejections) != 1
        or loser_rejections[0].get("owner") != loser_identity["owner"]
    ):
        raise RuntimeError(
            "overlap conflict was not produced by two fresh competing reserves"
        )
    winner_chain = validate_write_chain(
        lifecycle_events,
        winner_op_id,
        winner_identity["owner"],
        "overlap winner",
    )
    winner_publish = winner_chain["publish"]
    loser_reads = [
        event
        for event in lifecycle_events
        if event.get("event") == "grant_direct_read"
        and event.get("request_owner") == loser_identity["owner"]
        and event.get("op_id") == winner_op_id
        and event.get("file_id") == winner_publish.get("file_id")
        and event.get("logical_range") == winner_publish.get("logical_range")
        and event.get("extent_id") == winner_publish.get("extent_id")
        and event.get("extent_generation") == winner_publish.get("extent_generation")
        and event.get("checksum") == winner_publish.get("checksum")
        and type(event.get("read_lease_id")) is int
        and event["read_lease_id"] > 0
        and type(event.get("seq")) is int
        and event["seq"] > winner_publish["seq"]
    ]
    if len(loser_reads) != 1:
        raise RuntimeError(
            "overlap loser read is not bound to the winner published generation"
        )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-dir", type=Path, required=True)
    source_group = parser.add_mutually_exclusive_group(required=True)
    source_group.add_argument("--binary", type=Path)
    source_group.add_argument(
        "--production-dir",
        type=Path,
        help="import an already generated production history directory",
    )
    parser.add_argument("--checker-dir", type=Path, required=True)
    parser.add_argument(
        "--clojure", default=os.environ.get("CLOJURE", "clojure")
    )
    parser.add_argument(
        "--repo", type=Path, default=Path(__file__).resolve().parents[1]
    )
    parser.add_argument(
        "--source-head",
        help="40-hex commit identity for an exported source tree without .git",
    )
    parser.add_argument(
        "--source-identity-file",
        type=Path,
        help="JSON identity for an exported or patched source tree",
    )
    args = parser.parse_args()

    output = args.output_dir.resolve()
    if output.exists() and any(output.iterdir()):
        raise RuntimeError(f"output directory is not empty: {output}")
    output.mkdir(parents=True, exist_ok=True)
    checker = args.checker_dir.resolve()
    repo = args.repo.resolve()

    commands: list[str] = []
    production = output / "production"
    if args.binary is not None:
        binary = args.binary.resolve()
        if not binary.is_file():
            raise RuntimeError(f"missing multi-client generator binary: {binary}")
        generator_command = [str(binary), "--output-dir", str(production)]
        commands.append(shlex.join(generator_command))
        generated = run(generator_command)
        write_process_result(output, "generator", generated)
        if generated.returncode != 0:
            raise RuntimeError(
                f"multi-client generator failed rc={generated.returncode}:\n"
                f"stdout={generated.stdout.decode(errors='replace')}\n"
                f"stderr={generated.stderr.decode(errors='replace')}"
            )
    else:
        source = args.production_dir.resolve()
        if not source.is_dir():
            raise RuntimeError(f"missing production history directory: {source}")
        shutil.copytree(source, production)
        commands.append(f"import-production {shlex.quote(str(source))}")
        (output / "generator-import.json").write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "source": str(source),
                    "source_files": sorted(
                        str(path.relative_to(source))
                        for path in source.rglob("*")
                        if path.is_file()
                    ),
                },
                indent=2,
                sort_keys=True,
            )
            + "\n",
            encoding="utf-8",
        )

    summary_path = production / "generator-summary.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    cases = summary.get("cases")
    if (
        summary.get("verdict") != "accepted"
        or not isinstance(cases, list)
        or len(cases) != 7
        or sorted(summary.get("direct_owners", [])) != [10_001, 20_002]
        or summary.get("direct_grants", 0) < 2
        or summary.get("direct_grants") != summary.get("direct_stores")
        or summary.get("final_audit", {}).get("pending_operations") != 0
        or summary.get("final_audit", {}).get("reusable_extents") != 0
    ):
        raise RuntimeError("generator summary did not satisfy the bounded route gate")
    validate_case_contract(cases, production)
    validate_concurrency_witnesses(summary, production)
    validate_history_production_contract(summary, production)
    direct_read_mode = summary.get("direct_read_mode") is True
    if direct_read_mode:
        path_stats = summary.get("path_stats", {})
        observations = summary.get("direct_read_observations", 0)
        if (
            summary.get("schema_version")
            != "badfs.lifecycle.multiclient-history.v2"
            or observations <= 0
            or summary.get("direct_read_releases") != observations
            or summary.get("final_audit", {}).get("active_read_leases") != 0
            or path_stats.get("trusted_direct_read_ops") != observations
            or path_stats.get("trusted_direct_read_bytes", 0) <= 0
            or path_stats.get("blob_read_ops") != 0
            or path_stats.get("blob_read_bytes") != 0
            or not (production / "direct-read-trace.jsonl").is_file()
        ):
            raise RuntimeError("direct-read generator summary did not satisfy the strict path gate")

    checker_hashes = copy_checker_identity(checker, output)
    case_results: list[dict[str, object]] = []
    positive_passed = 0
    negative_rejected = 0
    for case in cases:
        name = case["name"]
        positive_history = production / case["positive_history"]
        negative_history = production / case["negative_history"]
        case_root = output / "checker" / name

        positive_analysis = case_root / "positive-analysis"
        positive_command = [
            args.clojure,
            "-M:check-rw-register",
            str(positive_history),
            str(positive_analysis),
        ]
        commands.append(
            f"(cd {shlex.quote(str(checker))} && {shlex.join(positive_command)})"
        )
        positive = run(positive_command, cwd=checker)
        write_process_result(case_root, "positive-checker", positive)
        checker_verdict(positive, expected_valid=True)
        positive_report = positive_analysis / "rw-register-analysis.edn"
        if not positive_report.is_file():
            raise RuntimeError(f"positive checker analysis missing for {name}")
        positive_passed += 1

        negative_analysis = case_root / "negative-analysis"
        negative_command = [
            args.clojure,
            "-M:check-rw-register",
            str(negative_history),
            str(negative_analysis),
        ]
        commands.append(
            f"(cd {shlex.quote(str(checker))} && {shlex.join(negative_command)})"
        )
        negative = run(negative_command, cwd=checker)
        write_process_result(case_root, "negative-checker", negative)
        checker_verdict(negative, expected_valid=False)
        negative_report = negative_analysis / "rw-register-analysis.edn"
        if not negative_report.is_file():
            raise RuntimeError(f"negative checker analysis missing for {name}")
        negative_rejected += 1

        case_results.append(
            {
                "name": name,
                "positive_history_sha256": sha256(positive_history),
                "negative_history_sha256": sha256(negative_history),
                "positive_rc": positive.returncode,
                "positive_valid": True,
                "negative_rc": negative.returncode,
                "negative_valid": False,
                "negative_mutation": case["negative_mutation"],
            }
        )

    if positive_passed != 7 or negative_rejected != 7:
        raise RuntimeError("real checker matrix was incomplete")

    head, identity_kind, worktree_status, identity_file_sha256 = source_identity(
        repo, args.source_head, args.source_identity_file
    )
    (output / "source.txt").write_text(
        f"repo={repo}\nhead={head}\nidentity={identity_kind}\n"
        f"worktree_status_begin\n{worktree_status}worktree_status_end\n",
        encoding="utf-8",
    )
    (output / "commands.txt").write_text(
        "\n".join(commands) + "\n", encoding="utf-8"
    )
    checker_boundary = (
        "BOUNDED_ONE_SERVER_TWO_CLIENT_DIRECT_READ_CHECKER\n"
        "Real Elle strict-serializable verdicts over seven histories whose payload read "
        "observations came from published-generation read-only mappings. "
        if direct_read_mode
        else "BOUNDED_ONE_SERVER_TWO_CLIENT_SOFTWARE_CHECKER_ONLY\n"
        "Real Elle strict-serializable verdicts over seven production RPC histories. "
    )
    (output / "claim-boundary.txt").write_text(
        checker_boundary
        + "No physical CXL/PMEM persistence, hardware revoke, cross-owner extent reuse, "
        "default POSIX cutover, cross-server transaction, IO500, or performance claim.\n",
        encoding="utf-8",
    )
    result = {
        "schema_version": (
            "badfs.lifecycle.multiclient-checker-result.v2"
            if direct_read_mode
            else "badfs.lifecycle.multiclient-checker-result.v1"
        ),
        "verdict": "accepted",
        "source_head": head,
        "source_identity": identity_kind,
        "source_identity_file_sha256": identity_file_sha256,
        "positive_passed": positive_passed,
        "negative_rejected": negative_rejected,
        "direct_read_mode": direct_read_mode,
        "checker": "elle-rw-register-strict-serializable",
        "checker_hashes": checker_hashes,
        "cases": case_results,
        "generator_summary": "production/generator-summary.json",
        "production_trace": "production/trace.jsonl",
        "concurrency_trace": "production/concurrency-trace.jsonl",
        "claim_boundary": (
            "bounded/one-server/two-client/simulator/direct-read"
            if direct_read_mode
            else "bounded/one-server/two-client/software/direct-candidate"
        ),
    }
    (output / "result.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )

    files = sorted(
        path
        for path in output.rglob("*")
        if path.is_file() and path.name != "SHA256SUMS"
    )
    (output / "SHA256SUMS").write_text(
        "".join(f"{sha256(path)}  {path.relative_to(output)}\n" for path in files),
        encoding="ascii",
    )
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
