#!/usr/bin/env python3
"""Produce replayable Blob-lifecycle process-crash/refinement evidence."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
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


def write_process_result(root: Path, prefix: str, result: subprocess.CompletedProcess[bytes]) -> None:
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
        seed = 61001 + index
        crash_command = [str(binary), "crash", str(case), point, str(seed)]
        recover_command = [str(binary), "recover", str(case), point]
        commands.extend((" ".join(crash_command), " ".join(recover_command)))
        crash = run(crash_command, expected=73)
        write_process_result(case, "crash", crash)
        recovery = run(recover_command, expected=0)
        write_process_result(case, "recovery", recovery)
        recovery_summary = json.loads(recovery.stdout)
        if recovery_summary.get("accepted") is not True:
            raise RuntimeError(f"recovery summary rejected {point}")

        checker_result = check_trace(
            sys.executable,
            checker,
            contract,
            case / "trace.jsonl",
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
                str(case / "trace.jsonl"),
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

    negative = output / "negative" / "publish_before_persist"
    negative.mkdir(parents=True)
    events = [
        json.loads(line)
        for line in (output / "trace.jsonl").read_text(encoding="utf-8").splitlines()
        if line
    ]
    publish = next(event for event in events if event["event"] == "publish" and event["op_id"] == 2)
    publish["persist_state"] = "not_persisted"
    publish["fault_point"] = "mutant_publish_before_persist"
    (negative / "trace.jsonl").write_text(
        "".join(json.dumps(event, sort_keys=True, separators=(",", ":")) + "\n" for event in events),
        encoding="utf-8",
    )
    negative_check = check_trace(
        sys.executable,
        checker,
        contract,
        negative / "trace.jsonl",
        negative / "invariants.json",
        negative / "counterexample.txt",
        expected=2,
    )
    write_process_result(negative, "checker", negative_check)
    negative_verdict = json.loads((negative / "invariants.json").read_text(encoding="utf-8"))
    if negative_verdict["verdict"] != "failed":
        raise RuntimeError("publish_before_persist mutant was not rejected")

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
        "SOFTWARE_FILE_BACKED_BLOB_LIFECYCLE_ONLY\n"
        "No client mmap, physical CXL/DAX, G3 persistence, cross-server transaction, "
        "mapping revocation, multi-client checker, POSIX cutover, IO500, or performance claim.\n",
        encoding="utf-8",
    )
    result = {
        "schema_version": "legofs.lifecycle.blob-crash-matrix-result.v1",
        "verdict": "accepted",
        "source_head": source,
        "source_identity": source_identity,
        "positive_case_count": len(cases),
        "positive_cases": cases,
        "negative_control": {
            "name": "publish_before_persist",
            "checker_rc": negative_check.returncode,
            "verdict": negative_verdict["verdict"],
            "first_failure_seq": negative_verdict["first_failure_seq"],
        },
        "representative_trace": "trace.jsonl",
        "claim_boundary": "software/file-backed/Blob/no-mmap",
    }
    (output / "result.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )

    files = sorted(path for path in output.rglob("*") if path.is_file() and path.name != "SHA256SUMS")
    (output / "SHA256SUMS").write_text(
        "".join(f"{sha256(path)}  {path.relative_to(output)}\n" for path in files),
        encoding="ascii",
    )
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
