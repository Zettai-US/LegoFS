#!/usr/bin/env python3
"""Check WAL-backed metadata tails, idle-peer progress and checkpoint recovery."""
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
cases = [(scenario, "none", None) for scenario in ("live", "before-frame", "after-frame", "checkpoint")]
cases += [
    ("live", "tail-independence", "Temporal properties were violated"),
    ("before-frame", "wal-before-reply", "Invariant WalBeforeReply is violated"),
    ("live", "layout-before-tail", "Invariant LayoutBeforeTail is violated"),
    ("after-frame", "paired-afterimage", "Invariant PairedFrame is violated"),
    ("live", "no-unrelated-D", "Invariant NoFalseD is violated"),
    ("checkpoint", "checkpoint-frame", "Invariant CheckpointSafe is violated"),
]
results = []
for scenario, removed, expected in cases:
    output = (args.output_root / f"{scenario}-{removed}").resolve()
    output.mkdir(parents=True, exist_ok=True)
    cfg = output / "model.cfg"
    cfg.write_text(f'SPECIFICATION Spec\nCONSTANT Scenario = "{scenario}"\nCONSTANT Removed = "{removed}"\n'
                   'INVARIANT TypeOK\nINVARIANT WalBeforeReply\nINVARIANT LayoutBeforeTail\n'
                   'INVARIANT PairedFrame\nINVARIANT NoFalseD\nINVARIANT CheckpointSafe\n'
                   'INVARIANT RecoverySafe\nPROPERTY Completes\nCHECK_DEADLOCK FALSE\n')
    checked = subprocess.run(["java", "-cp", str(jar.resolve()), "tlc2.TLC", "-workers", "4",
        "-config", str(cfg), "-metadir", str(output / "states"), "MetadataWalTail.tla"],
        cwd=root, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    (output / "tlc.log").write_text(checked.stdout)
    passed = checked.returncode == 0 if expected is None else checked.returncode != 0 and expected in checked.stdout
    results.append({"scenario": scenario, "removed": removed, "passed": passed,
                    "expected": expected, "rc": checked.returncode})
summary = {"status": "PASS" if all(r["passed"] for r in results) else "FAIL", "results": results,
           "model_sha256": hashlib.sha256((root / "MetadataWalTail.tla").read_bytes()).hexdigest(),
           "scope": "software WAL/metadata-tail ordering and recovery, not physical hardware certification"}
(args.output_root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))
raise SystemExit(0 if summary["status"] == "PASS" else 1)
