#!/usr/bin/env python3
"""Reproduce the observed drain/snoop race; do not modify the simulator."""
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
for retry in (False, True):
    name = "observed-rejects-shared-snoop" if not retry else "specification-releases-shared-holder"
    output = (args.output_root / name).resolve()
    output.mkdir(parents=True, exist_ok=True)
    cfg = output / "model.cfg"
    cfg.write_text("SPECIFICATION Spec\nCONSTANT RetryDowngradedHolder = " + str(retry).upper() + "\nINVARIANT TypeOK\nINVARIANT NoSpuriousFault\nINVARIANT NoDirtyLoss\nINVARIANT HolderAgreement\nINVARIANT BoundedReleaseWork\nPROPERTY DrainCompletes\nCHECK_DEADLOCK FALSE\n")
    command = ["java", "-cp", str(args.jar.resolve()), "tlc2.TLC", "-workers", "4", "-config", str(cfg), "-metadir", str(output / "states"), "DrainSnoopRace.tla"]
    checked = subprocess.run(command, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    (output / "tlc.log").write_text(checked.stdout)
    passed = checked.returncode == 0 if retry else "Invariant NoSpuriousFault is violated" in checked.stdout
    results.append({"case": name, "expected_verdict": passed, "rc": checked.returncode, "command": command})
summary = {"status": "PASS" if all(r["expected_verdict"] for r in results) else "FAIL", "scope": "bounded release abstraction; implementation also requires wire-level regressions", "model_sha256": hashlib.sha256((ROOT / "DrainSnoopRace.tla").read_bytes()).hexdigest(), "results": results}
(args.output_root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))
raise SystemExit(0 if summary["status"] == "PASS" else 1)
