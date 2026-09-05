#!/usr/bin/env python3
"""Check retryable seqlock snapshots without weakening validation."""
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
results = []
for name, retry, validate, violation in (
    ("validated-retry", True, True, None),
    ("without-retry", False, True, "NoFalseFailure"),
    ("without-validation", True, False, "NoUnvalidatedApply"),
):
    output = (args.output_root / name).resolve()
    output.mkdir(parents=True, exist_ok=True)
    cfg = output / "model.cfg"
    cfg.write_text(f"SPECIFICATION Spec\nCONSTANT RetryChanging = {str(retry).upper()}\nCONSTANT ValidateSnapshot = {str(validate).upper()}\nINVARIANT TypeOK\nINVARIANT NoFalseFailure\nINVARIANT NoUnvalidatedApply\nPROPERTY EventuallyApplied\nCHECK_DEADLOCK FALSE\n")
    command = ["java", "-cp", str(args.jar.resolve()), "tlc2.TLC", "-workers", "4", "-config", str(cfg), "-metadir", str(output / "states"), "ApplySnapshotRetry.tla"]
    checked = subprocess.run(command, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    (output / "tlc.log").write_text(checked.stdout)
    passed = checked.returncode == 0 if violation is None else f"Invariant {violation} is violated" in checked.stdout
    results.append({"case": name, "expected_verdict": passed, "rc": checked.returncode, "command": command})
summary = {"status": "PASS" if all(r["expected_verdict"] for r in results) else "FAIL", "model_sha256": hashlib.sha256((ROOT / "ApplySnapshotRetry.tla").read_bytes()).hexdigest(), "results": results}
(args.output_root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))
raise SystemExit(0 if summary["status"] == "PASS" else 1)
