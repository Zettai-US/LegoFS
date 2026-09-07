#!/usr/bin/env python3
"""Check one parked rollover request completed by real state transitions."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parent
MODULE = ROOT / "RolloverCompletionWait.tla"
JAR_SHA256 = "fa18543e44ed5974a85bd2c60c0dc16620ae117680ea8e693d2691999ed90b22"
INVARIANTS = [
    "TypeOK",
    "SingleSubmission",
    "NoParkedCredit",
    "DetachRequiresApply",
    "DetachRequiresCatalogClose",
    "DetachRequiresGrace",
    "FreshGrantRequiresDetach",
    "ReuseRequiresDurable",
]
CASES = [
    ("none", None, True),
    ("client-retry", "SingleSubmission", False),
    ("parked-credit", "NoParkedCredit", False),
    ("detach-before-grace", "DetachRequiresGrace", False),
    ("time-authorizes-grant", "FreshGrantRequiresDetach", False),
    ("reuse-before-d", "ReuseRequiresDurable", False),
    ("wait-for-d", "LIVENESS", True),
    ("missing-wake", "LIVENESS", True),
]


def violation(log):
    match = re.search(r"Invariant ([A-Za-z0-9_]+) is violated", log)
    if match:
        return match.group(1)
    if "Temporal properties were violated" in log or "is violated by the behavior" in log:
        return "LIVENESS"
    return None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument(
        "--jar",
        type=Path,
        default=ROOT.parent / "io500-fsync-pipeline/.tools/tla2tools-1.7.2.jar",
    )
    args = parser.parse_args()
    if hashlib.sha256(args.jar.read_bytes()).hexdigest() != JAR_SHA256:
        raise SystemExit("unrecognized TLC jar")
    args.output_root.mkdir(parents=True, exist_ok=False)
    results = []
    for removed, expected, check_liveness in CASES:
        output = args.output_root / removed
        output.mkdir()
        config = output / "model.cfg"
        lines = ["SPECIFICATION Spec", f'CONSTANT Removed = "{removed}"']
        lines.extend(f"INVARIANT {name}" for name in INVARIANTS)
        if check_liveness:
            lines.append("PROPERTY Completes")
        lines.append("CHECK_DEADLOCK FALSE")
        config.write_text("\n".join(lines) + "\n")
        command = [
            "java", "-cp", str(args.jar.resolve()), "tlc2.TLC", "-workers",
            str(args.workers), "-config", str(config), "-metadir",
            str(output / "states"), MODULE.name,
        ]
        run = subprocess.run(
            command, cwd=ROOT, text=True, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        (output / "tlc.log").write_text(run.stdout)
        observed = violation(run.stdout)
        passed = run.returncode == 0 if expected is None else observed == expected
        results.append({
            "label": removed,
            "expected": expected,
            "observed": observed,
            "rc": run.returncode,
            "passed": passed,
            "command": command,
        })
    summary = {
        "status": "PASS" if all(row["passed"] for row in results) else "FAIL",
        "model_sha256": hashlib.sha256(MODULE.read_bytes()).hexdigest(),
        "results": results,
    }
    (args.output_root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))
    raise SystemExit(0 if summary["status"] == "PASS" else 1)


if __name__ == "__main__":
    main()
