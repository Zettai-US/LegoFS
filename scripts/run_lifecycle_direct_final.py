#!/usr/bin/env python3
"""Produce replayable bounded direct-final crash/refinement evidence."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys


POINTS = [
    "layout_after_alloc",
    "after_reserve",
    "after_prepare",
    "store_before_commit",
    "persist_eio",
    "persist_before_commit",
    "commit_before_publish",
    "publish_before_reply",
    "revoke_in_flight",
]

DIRECT_STORE_POINTS = {
    "store_before_commit",
    "persist_eio",
    "persist_before_commit",
    "commit_before_publish",
    "publish_before_reply",
    "revoke_in_flight",
}


def run(
    command: list[str], *, expected: int, cwd: Path | None = None
) -> subprocess.CompletedProcess[bytes]:
    result = subprocess.run(
        command, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False
    )
    if result.returncode != expected:
        raise RuntimeError(
            f"command returned {result.returncode}, expected {expected}: {command!r}\n"
            f"stdout={result.stdout.decode(errors='replace')}\n"
            f"stderr={result.stderr.decode(errors='replace')}"
        )
    return result


def write_process_result(
    root: Path, prefix: str, result: subprocess.CompletedProcess[bytes]
) -> None:
    (root / f"{prefix}.stdout").write_bytes(result.stdout)
    (root / f"{prefix}.stderr").write_bytes(result.stderr)
    (root / f"{prefix}.rc").write_text(f"{result.returncode}\n", encoding="ascii")


def check_trace(
    python: str,
    checker: Path,
    contract: Path,
    trace: Path,
    output: Path,
    counterexample: Path,
    expected: int,
) -> subprocess.CompletedProcess[bytes]:
    return run(
        [
            python,
            str(checker),
            "--trace",
            str(trace),
            "--contract",
            str(contract),
            "--output",
            str(output),
            "--counterexample",
            str(counterexample),
        ],
        expected=expected,
    )


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write_mutant(events: list[dict[str, object]], path: Path) -> None:
    path.write_text(
        "".join(
            json.dumps(event, sort_keys=True, separators=(",", ":")) + "\n"
            for event in events
        ),
        encoding="utf-8",
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument(
        "--source-head",
        help="40-hex commit identity for an exported source tree without .git",
    )
    args = parser.parse_args()

    output = args.output_dir.resolve()
    if output.exists() and any(output.iterdir()):
        raise RuntimeError(f"output directory is not empty: {output}")
    output.mkdir(parents=True, exist_ok=True)
    binary = args.binary.resolve()
    if not binary.is_file():
        raise RuntimeError(f"missing lifecycle harness binary: {binary}")

    repo = args.repo.resolve()
    checker = repo / "scripts" / "check_lifecycle_trace.py"
    renderer = repo / "scripts" / "render_lifecycle_trace.py"
    contract = repo / "models" / "direct-final-lifecycle" / "lifecycle-contract.json"
    commands: list[str] = []
    cases: list[dict[str, object]] = []

    for index, point in enumerate(POINTS):
        case = output / "cases" / point
        case.mkdir(parents=True)
        seed = 71001 + index
        crash_command = [str(binary), "crash-direct", str(case), point, str(seed)]
        recover_command = [str(binary), "recover-direct", str(case), point]
        commands.extend((shlex.join(crash_command), shlex.join(recover_command)))
        crash = run(crash_command, expected=73)
        write_process_result(case, "crash", crash)
        recovery = run(recover_command, expected=0)
        write_process_result(case, "recovery", recovery)
        recovery_summary = json.loads(recovery.stdout)
        if recovery_summary.get("accepted") is not True:
            raise RuntimeError(f"recovery summary rejected {point}")
        if recovery_summary.get("data_path") != "direct-final":
            raise RuntimeError(f"unexpected data path for {point}")

        trace = case / "trace.jsonl"
        events = [json.loads(line) for line in trace.read_text().splitlines() if line]
        direct_grants = [
            event
            for event in events
            if event["op_id"] == 2 and event["event"] == "grant_direct"
        ]
        direct_stores = [
            event
            for event in events
            if event["op_id"] == 2 and event["event"] == "store_direct"
        ]
        if point in DIRECT_STORE_POINTS and (not direct_grants or not direct_stores):
            raise RuntimeError(f"direct mapping path missing from {point}")

        checker_result = check_trace(
            sys.executable,
            checker,
            contract,
            trace,
            case / "invariants.json",
            case / "counterexample.txt",
            expected=0,
        )
        write_process_result(case, "checker", checker_result)
        render_result = run(
            [
                sys.executable,
                str(renderer),
                "--trace",
                str(trace),
                "--output-dir",
                str(case),
            ],
            expected=0,
        )
        write_process_result(case, "renderer", render_result)
        cases.append(
            {
                "failpoint": point,
                "seed": seed,
                "crash_rc": crash.returncode,
                "recovery_rc": recovery.returncode,
                "checker_verdict": json.loads(
                    (case / "invariants.json").read_text(encoding="utf-8")
                )["verdict"],
                "read": recovery_summary["read"],
                "operation_status": recovery_summary["operation_status"],
                "reuse_verified": recovery_summary["reuse_verified"],
                "direct_grant_events": len(direct_grants),
                "direct_store_events": len(direct_stores),
            }
        )

    representative = output / "cases" / "commit_before_publish" / "trace.jsonl"
    shutil.copyfile(representative, output / "trace.jsonl")
    check_trace(
        sys.executable,
        checker,
        contract,
        output / "trace.jsonl",
        output / "invariants.json",
        output / "counterexample.txt",
        expected=0,
    )
    run(
        [
            sys.executable,
            str(renderer),
            "--trace",
            str(output / "trace.jsonl"),
            "--output-dir",
            str(output),
        ],
        expected=0,
    )

    representative_events = [
        json.loads(line)
        for line in (output / "trace.jsonl").read_text(encoding="utf-8").splitlines()
        if line
    ]
    negative_controls: list[dict[str, object]] = []

    publish_dir = output / "negative" / "publish_before_persist"
    publish_dir.mkdir(parents=True)
    publish_events = [dict(event) for event in representative_events]
    publish = next(
        event
        for event in publish_events
        if event["event"] == "publish" and event["op_id"] == 2
    )
    publish["persist_state"] = "not_persisted"
    publish["fault_point"] = "mutant_publish_before_persist"
    write_mutant(publish_events, publish_dir / "trace.jsonl")
    publish_check = check_trace(
        sys.executable,
        checker,
        contract,
        publish_dir / "trace.jsonl",
        publish_dir / "invariants.json",
        publish_dir / "counterexample.txt",
        expected=2,
    )
    write_process_result(publish_dir, "checker", publish_check)
    publish_verdict = json.loads(
        (publish_dir / "invariants.json").read_text(encoding="utf-8")
    )
    negative_controls.append(
        {
            "name": "publish_before_persist",
            "checker_rc": publish_check.returncode,
            "verdict": publish_verdict["verdict"],
            "first_failure_seq": publish_verdict["first_failure_seq"],
        }
    )

    fence_dir = output / "negative" / "direct_store_without_fence"
    fence_dir.mkdir(parents=True)
    fence_events = [dict(event) for event in representative_events]
    direct_store = next(
        event
        for event in fence_events
        if event["event"] == "store_direct" and event["op_id"] == 2
    )
    direct_store["fenced"] = False
    direct_store["fault_point"] = "mutant_direct_store_without_fence"
    write_mutant(fence_events, fence_dir / "trace.jsonl")
    fence_check = check_trace(
        sys.executable,
        checker,
        contract,
        fence_dir / "trace.jsonl",
        fence_dir / "invariants.json",
        fence_dir / "counterexample.txt",
        expected=2,
    )
    write_process_result(fence_dir, "checker", fence_check)
    fence_verdict = json.loads(
        (fence_dir / "invariants.json").read_text(encoding="utf-8")
    )
    negative_controls.append(
        {
            "name": "direct_store_without_fence",
            "checker_rc": fence_check.returncode,
            "verdict": fence_verdict["verdict"],
            "first_failure_seq": fence_verdict["first_failure_seq"],
        }
    )
    if any(control["verdict"] != "failed" for control in negative_controls):
        raise RuntimeError("a direct-final negative control was not rejected")

    if args.source_head is not None:
        if re.fullmatch(r"[0-9a-f]{40}", args.source_head) is None:
            raise RuntimeError("--source-head must be a full lowercase 40-hex commit")
        source = args.source_head
        status = "EXPORTED_COMMIT_TREE (identity supplied by runner invocation)\n"
        source_identity = "provided_export_commit"
    else:
        source = run(["git", "rev-parse", "HEAD"], expected=0, cwd=repo).stdout.decode().strip()
        status = run(["git", "status", "--short"], expected=0, cwd=repo).stdout.decode()
        source_identity = "git_worktree"
    (output / "source.txt").write_text(
        f"repo={repo}\nhead={source}\nworktree_status_begin\n{status}worktree_status_end\n",
        encoding="utf-8",
    )
    (output / "commands.txt").write_text("\n".join(commands) + "\n", encoding="utf-8")
    (output / "claim-boundary.txt").write_text(
        "BOUNDED_SINGLE_SERVER_SINGLE_OWNER_SOFTWARE_DIRECT_FINAL\n"
        "File-backed v2 pool and trusted unmap only. No physical CXL/DAX, "
        "hardware revocation, cross-owner reuse, multi-client checker, default POSIX "
        "cutover, IO500, or performance claim.\n",
        encoding="utf-8",
    )
    result = {
        "schema_version": "legofs.lifecycle.direct-final-result.v1",
        "verdict": "accepted",
        "source_head": source,
        "source_identity": source_identity,
        "positive_case_count": len(cases),
        "positive_cases": cases,
        "negative_controls": negative_controls,
        "representative_trace": "trace.jsonl",
        "claim_boundary": "bounded/single-server/single-owner/software-direct-final",
    }
    (output / "result.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )

    files = sorted(
        path for path in output.rglob("*") if path.is_file() and path.name != "SHA256SUMS"
    )
    (output / "SHA256SUMS").write_text(
        "".join(f"{sha256(path)}  {path.relative_to(output)}\n" for path in files),
        encoding="ascii",
    )
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
