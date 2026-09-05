#!/usr/bin/env python3
"""Check packed-segment CBO/mprotect exclusion using the locked TLC tool."""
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
assert hashlib.sha256(args.jar.read_bytes()).hexdigest() == "fa18543e44ed5974a85bd2c60c0dc16620ae117680ea8e693d2691999ed90b22"
results = []
for stable in (True, False):
    name = "stable-protection" if stable else "without-stable-protection"
    output = (args.output_root / name).resolve()
    output.mkdir(parents=True, exist_ok=True)
    cfg = output / "model.cfg"
    cfg.write_text("SPECIFICATION Spec\nCONSTANT StableProtection = " + str(stable).upper() + "\nINVARIANT TypeOK\nINVARIANT CleanAccessNeverFaults\nPROPERTY BothWorkersComplete\nCHECK_DEADLOCK FALSE\n")
    command = ["java", "-cp", str(args.jar.resolve()), "tlc2.TLC", "-workers", "4", "-config", str(cfg), "-metadir", str(output / "states"), "WriterMappingAccess.tla"]
    checked = subprocess.run(command, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    (output / "tlc.log").write_text(checked.stdout)
    passed = (checked.returncode == 0) if stable else "Invariant CleanAccessNeverFaults is violated" in checked.stdout
    results.append({"case": name, "expected_verdict": passed, "rc": checked.returncode, "command": command})
summary = {"status": "PASS" if all(r["expected_verdict"] for r in results) else "FAIL", "model_sha256": hashlib.sha256((ROOT / "WriterMappingAccess.tla").read_bytes()).hexdigest(), "results": results}
(args.output_root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))
raise SystemExit(0 if summary["status"] == "PASS" else 1)
