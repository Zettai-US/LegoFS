#!/usr/bin/env python3
"""Check admission wakeups without timer progress or client resubmission."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

root = Path(__file__).resolve().parent
parser = argparse.ArgumentParser()
parser.add_argument("--output-root", type=Path, required=True)
args = parser.parse_args()
jar = root.parent / "io500-fsync-pipeline/.tools/tla2tools-1.7.2.jar"
if hashlib.sha256(jar.read_bytes()).hexdigest() != "fa18543e44ed5974a85bd2c60c0dc16620ae117680ea8e693d2691999ed90b22":
    raise SystemExit("unrecognized TLC jar")
results = []
for scenario, removed, expected in (
    ("epoch", "none", None),
    ("epoch", "late-capture", "Temporal properties were violated"),
    ("mutex", "none", None),
    ("mutex", "wrong-event", "Temporal properties were violated"),
    ("parent", "none", None),
    ("parent", "return-retry", "Invariant NoClientRetry is violated"),
):
    output = (args.output_root / (scenario + "-" + removed)).resolve()
    output.mkdir(parents=True, exist_ok=False)
    (output / "AdmissionWakeup.tla").write_bytes((root / "AdmissionWakeup.tla").read_bytes())
    cfg = output / "model.cfg"
    cfg.write_text(f'SPECIFICATION Spec\nCONSTANT Removed = "{removed}"\nCONSTANT Scenario = "{scenario}"\n'
                   'INVARIANT Safety\nINVARIANT NoClientRetry\n'
                   'PROPERTY Completes\nCHECK_DEADLOCK FALSE\n')
    checked = subprocess.run(["java", "-cp", str(jar.resolve()), "tlc2.TLC", "-workers", "4",
        "-config", str(cfg), "-metadir", str(output / "states"), "AdmissionWakeup.tla"],
        cwd=root, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    (output / "tlc.log").write_text(checked.stdout)
    passed = checked.returncode == 0 if expected is None else checked.returncode != 0 and expected in checked.stdout
    results.append({"scenario": scenario, "removed": removed, "passed": passed, "expected": expected, "rc": checked.returncode})
summary = {"status": "PASS" if all(r["passed"] for r in results) else "FAIL", "results": results,
           "model_sha256": hashlib.sha256((root / "AdmissionWakeup.tla").read_bytes()).hexdigest(),
           "scope": "one authority transition, one requester, fair real completion; not full protocol, BI, or crash correctness"}
(args.output_root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))
raise SystemExit(0 if summary["status"] == "PASS" else 1)
