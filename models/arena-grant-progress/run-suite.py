#!/usr/bin/env python3
"""Prove that arena grant persistence cannot join an open payload-D cut."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import subprocess


ROOT = Path(__file__).resolve().parent
MODULE = ROOT / "ArenaGrantProgress.tla"
JAR_SHA256 = "fa18543e44ed5974a85bd2c60c0dc16620ae117680ea8e693d2691999ed90b22"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    digest.update(path.read_bytes())
    return digest.hexdigest()


def run(java: str, jar: Path, output: Path, name: str, enabled: bool) -> dict[str, object]:
    target = output / name
    target.mkdir(parents=True, exist_ok=True)
    features = '{"DEPENDENCY_INDEPENDENT_GRANT_CUT"}' if enabled else "{}"
    config = "\n".join(
        (
            "SPECIFICATION FairSpec",
            "CONSTANTS",
            f"  EnabledFeatures = {features}",
            "  CommitCount = 2",
            "INVARIANT TypeOK",
            "INVARIANT DurabilityIsDependencyClosed",
            "INVARIANT ReturnedGrantIsRecoverable",
            "PROPERTY EventuallyCompletes",
            "CHECK_DEADLOCK TRUE",
            "",
        )
    )
    (target / "model.cfg").write_text(config, encoding="utf-8")
    completed = subprocess.run(
        [
            java,
            "-XX:+UseParallelGC",
            "-cp",
            str(jar),
            "tlc2.TLC",
            "-workers",
            "4",
            "-config",
            str(target / "model.cfg"),
            "-metadir",
            str(target / "states"),
            MODULE.name,
        ],
        cwd=ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
    )
    (target / "tlc.log").write_text(completed.stdout, encoding="utf-8")
    result = {
        "name": name,
        "exit_status": completed.returncode,
        "complete": "Model checking completed. No error has been found." in completed.stdout,
        "deadlock": "Deadlock reached." in completed.stdout,
        "liveness_violation": "Temporal properties were violated" in completed.stdout,
    }
    (target / "result.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--java", default="java")
    parser.add_argument(
        "--jar",
        type=Path,
        default=ROOT.parent / "io500-fsync-pipeline" / ".tools" / "tla2tools-1.7.2.jar",
    )
    parser.add_argument("--output-root", type=Path, required=True)
    args = parser.parse_args()
    jar = args.jar.resolve()
    output = args.output_root.resolve()
    if not jar.is_file() or sha256(jar) != JAR_SHA256:
        raise SystemExit(f"missing or untrusted locked TLC jar: {jar}")
    output.mkdir(parents=True, exist_ok=True)

    positive = run(args.java, jar, output, "independent-grant-cut", True)
    joined = run(args.java, jar, output, "grant-joins-open-payload-cut", False)
    if not positive["complete"]:
        raise SystemExit("dependency-independent grant protocol failed")
    if not (joined["deadlock"] or joined["liveness_violation"]):
        raise SystemExit("payload-joined grant unexpectedly made progress")

    summary = {
        "status": "PASS",
        "positive": positive,
        "joined_cut_rejected": joined,
        "required_rule": "DEPENDENCY_INDEPENDENT_GRANT_CUT",
    }
    (output / "summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
