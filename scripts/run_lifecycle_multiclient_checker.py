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
        head = identity.get("baseline_commit", identity.get("commit"))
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
