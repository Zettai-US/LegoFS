#!/usr/bin/env python3
"""Check bounded dispatch progress across reader grace and receipt/CQ waits."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parent
parser = argparse.ArgumentParser()
parser.add_argument("--output-root", type=Path, required=True)
parser.add_argument("--jar", type=Path, default=ROOT.parent / "io500-fsync-pipeline/.tools/tla2tools-1.7.2.jar")
args = parser.parse_args()
if hashlib.sha256(args.jar.read_bytes()).hexdigest() != "fa18543e44ed5974a85bd2c60c0dc16620ae117680ea8e693d2691999ed90b22":
    raise SystemExit("unrecognized TLC jar")
cases = (
    ("none", None),
    ("reader-reserve", "Temporal properties were violated"),
    ("receipt-reserve", "Temporal properties were violated"),
    ("shared-reserve", "Temporal properties were violated"),
    ("reader-protection", "Invariant NoUnsafeReuse is violated"),
    ("reader-bound", "Invariant BoundedProgress is violated"),
    ("reader-fairness", "Temporal properties were violated"),
)
results = []
for removed, expected in cases:
    output = (args.output_root / removed).resolve()
    output.mkdir(parents=True, exist_ok=False)
    cfg = output / "model.cfg"
    cfg.write_text('SPECIFICATION Spec\nCONSTANT Removed = "' + removed + '"\nINVARIANT NoUnsafeReuse\nINVARIANT BoundedProgress\nINVARIANT NoInventedDurability\nPROPERTY Completes\nCHECK_DEADLOCK FALSE\n')
    command = ["java", "-cp", str(args.jar.resolve()), "tlc2.TLC", "-workers", "4", "-config", str(cfg), "-metadir", str(output / "states"), "ReaderGraceAdmission.tla"]
    checked = subprocess.run(command, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    (output / "tlc.log").write_text(checked.stdout)
    passed = checked.returncode == 0 if expected is None else checked.returncode != 0 and expected in checked.stdout
    results.append({"removed": removed, "expected": expected, "passed": passed, "rc": checked.returncode, "command": command})
summary = {"status": "PASS" if all(r["passed"] for r in results) else "FAIL", "model_sha256": hashlib.sha256((ROOT / "ReaderGraceAdmission.tla").read_bytes()).hexdigest(), "results": results}
(args.output_root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))
raise SystemExit(0 if summary["status"] == "PASS" else 1)
