#!/usr/bin/env python3
"""Check the bounded execution domain, including global-queue counterexamples."""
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
for name, harts, global_queue, removed, expect_success in (
    ("per-agent-two", 2, False, "none", True),
    ("global-two", 2, True, "none", False),
    ("global-one", 1, True, "none", True),
    ("global-one-drop-provider", 1, True, "drop-provider", False),
    ("global-one-ignore-failure", 1, True, "ignore-failure", False),
):
    output = (args.output_root / name).resolve()
    output.mkdir(parents=True, exist_ok=True)
    cfg = output / "model.cfg"
    cfg.write_text('SPECIFICATION Spec\nCONSTANT Removed = "' + removed + '"\n'
                   + f'CONSTANT HartCount = {harts}\nCONSTANT GlobalQueue = {str(global_queue).upper()}\n'
                   + 'INVARIANT TypeOK\nINVARIANT NoEarlySuccessfulFence\n'
                   + 'PROPERTY Completes\nCHECK_DEADLOCK FALSE\n')
    command = ["java", "-cp", str(args.jar.resolve()), "tlc2.TLC", "-workers", "4",
               "-config", str(cfg), "-metadir", str(output / "states"), "OrderingAgentPending.tla"]
    checked = subprocess.run(command, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    (output / "tlc.log").write_text(checked.stdout)
    passed = (checked.returncode == 0 if expect_success else
              checked.returncode != 0 and "Invariant NoEarlySuccessfulFence is violated" in checked.stdout)
    results.append({"case": name, "hart_count": harts, "global_queue": global_queue,
                    "removed": removed, "expect_success": expect_success,
                    "expected_verdict": passed, "rc": checked.returncode, "command": command})
summary = {"status": "PASS" if all(r["expected_verdict"] for r in results) else "FAIL",
           "scope": "one/two serialized hart agents, pending/in-flight private provider completions; no physical durability or ISA/CXL certification",
           "model_sha256": hashlib.sha256((ROOT / "OrderingAgentPending.tla").read_bytes()).hexdigest(),
           "results": results}
(args.output_root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))
raise SystemExit(0 if summary["status"] == "PASS" else 1)
