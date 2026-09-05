#!/usr/bin/env python3
"""Bound producer lead, not just the foreground's own apply work."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

root = Path(__file__).resolve().parent
parser = argparse.ArgumentParser()
parser.add_argument("--output-root", type=Path, required=True)
parser.add_argument("--jar", type=Path, default=root.parent / "io500-fsync-pipeline/.tools/tla2tools-1.7.2.jar")
args = parser.parse_args()
if hashlib.sha256(args.jar.read_bytes()).hexdigest() != "fa18543e44ed5974a85bd2c60c0dc16620ae117680ea8e693d2691999ed90b22":
    raise SystemExit("unrecognized TLC jar")
results = []
for removed, expected in (
    ("none", None),
    ("no-credit-bound", "Invariant BoundedUnappliedTail is violated"),
    ("retain-admission", "Invariant WaitReleasesAdmission is violated"),
    ("apply-waits-for-d", "Temporal properties were violated"),
    ("unbounded-batch", "Invariant BoundedWorkerBatch is violated"),
    ("reuse-before-d", "Invariant ReuseRequiresD is violated"),
):
    output = (args.output_root / removed).resolve()
    output.mkdir(parents=True, exist_ok=True)
    cfg = output / "model.cfg"
    cfg.write_text(f'SPECIFICATION Spec\nCONSTANT Removed = "{removed}"\n'
                   'CONSTANT Total = 8\nCONSTANT CreditLimit = 4\nCONSTANT BatchLimit = 2\n'
                   'INVARIANT TypeOK\nINVARIANT BoundedUnappliedTail\n'
                   'INVARIANT BoundedWorkerBatch\nINVARIANT WaitReleasesAdmission\n'
                   'INVARIANT ReuseRequiresD\nPROPERTY Completes\nCHECK_DEADLOCK FALSE\n')
    cmd = ["java", "-cp", str(args.jar.resolve()), "tlc2.TLC", "-workers", "4",
           "-config", str(cfg), "-metadir", str(output / "states"), "ProducerApplyCredit.tla"]
    checked = subprocess.run(cmd, cwd=root, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    (output / "tlc.log").write_text(checked.stdout)
    passed = checked.returncode == 0 if expected is None else checked.returncode != 0 and expected in checked.stdout
    results.append({"removed": removed, "expected": expected, "passed": passed, "rc": checked.returncode})
summary = {"status": "PASS" if all(r["passed"] for r in results) else "FAIL", "results": results,
           "model_sha256": hashlib.sha256((root / "ProducerApplyCredit.tla").read_bytes()).hexdigest(),
           "scope": "bounded producer lead and fair apply, not a wall-time or hardware proof"}
(args.output_root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))
raise SystemExit(0 if summary["status"] == "PASS" else 1)
