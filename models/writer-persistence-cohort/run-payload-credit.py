#!/usr/bin/env python3
"""Bound payload reservation credit and check partial-budget drain admission."""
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
    ("no-byte-bound", "Invariant BoundedPending is violated"),
    ("no-pressure-flush", "Temporal properties were violated"),
    ("no-quiescence", "Temporal properties were violated"),
    ("early-credit", "Invariant BoundedPending is violated"),
    ("omit-clean", "Invariant NoFalseD is violated"),
):
    output = (args.output_root / removed).resolve()
    output.mkdir(parents=True, exist_ok=True)
    cfg = output / "model.cfg"
    cfg.write_text(f'SPECIFICATION Spec\nCONSTANT Removed = "{removed}"\n'
                   'INVARIANT TypeOK\nINVARIANT BoundedPending\nINVARIANT NoFalseD\n'
                   'PROPERTY Completes\nCHECK_DEADLOCK FALSE\n')
    cmd = ["java", "-cp", str(args.jar.resolve()), "tlc2.TLC", "-workers", "4",
           "-config", str(cfg), "-metadir", str(output / "states"), "PayloadCredit.tla"]
    checked = subprocess.run(cmd, cwd=root, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    (output / "tlc.log").write_text(checked.stdout)
    passed = checked.returncode == 0 if expected is None else checked.returncode != 0 and expected in checked.stdout
    results.append({"removed": removed, "expected": expected, "passed": passed, "rc": checked.returncode})
summary = {"status": "PASS" if all(r["passed"] for r in results) else "FAIL", "results": results,
           "model_sha256": hashlib.sha256((root / "PayloadCredit.tla").read_bytes()).hexdigest(),
           "scope": "reservation work bound and exclusive partial-budget drain; not wall-time or hardware proof"}
(args.output_root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))
raise SystemExit(0 if summary["status"] == "PASS" else 1)
