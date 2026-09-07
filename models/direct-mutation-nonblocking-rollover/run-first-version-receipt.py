#!/usr/bin/env python3
"""Check the one-way transition from first direct version to authoritative publication."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parent
p = argparse.ArgumentParser()
p.add_argument('--output-root', type=Path, required=True)
p.add_argument('--jar', type=Path, default=ROOT.parent / 'io500-fsync-pipeline/.tools/tla2tools-1.7.2.jar')
a = p.parse_args()
if hashlib.sha256(a.jar.read_bytes()).hexdigest() != 'fa18543e44ed5974a85bd2c60c0dc16620ae117680ea8e693d2691999ed90b22':
    raise SystemExit('unrecognized TLC jar')
cases = [
    ("fsync", "none", None),
    ("fsync", "first-version", "Invariant NoOrphanReceipt is violated"),
    ("truncate-fd", "none", None),
    ("truncate-path", "none", None),
    ("truncate-fd", "truncate-first-version", "Invariant NoOrphanReceipt is violated"),
    ("truncate-path", "truncate-first-version", "Invariant NoOrphanReceipt is violated"),
    ("truncate-fd", "eof-layout", "Invariant HoleExtensionDoesNotRejectFirstWrite is violated"),
    ("truncate-path", "eof-layout", "Invariant HoleExtensionDoesNotRejectFirstWrite is violated"),
]
results = []
for scenario, removed, expected in cases:
    label = scenario + "-" + removed
    out = (a.output_root / label).resolve()
    out.mkdir(parents=True, exist_ok=False)
    cfg = out / 'model.cfg'
    cfg.write_text(f'SPECIFICATION Spec\nCONSTANT Removed = "{removed}"\nCONSTANT Scenario = "{scenario}"\nINVARIANT HoleExtensionDoesNotRejectFirstWrite\nINVARIANT NoOrphanReceipt\nINVARIANT NoSecondDirectVersion\nINVARIANT ClosureHasEvidence\nPROPERTY Completes\nCHECK_DEADLOCK FALSE\n')
    command = ['java', '-cp', str(a.jar.resolve()), 'tlc2.TLC', '-workers', '4', '-config', str(cfg), '-metadir', str(out / 'states'), 'FirstVersionReceipt.tla']
    run = subprocess.run(command, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    (out / 'tlc.log').write_text(run.stdout)
    passed = run.returncode == 0 if expected is None else run.returncode != 0 and expected in run.stdout
    results.append(dict(label=label, expected=expected, rc=run.returncode, passed=passed, command=command))
summary = dict(status='PASS' if all(r['passed'] for r in results) else 'FAIL', model_sha256=hashlib.sha256((ROOT/'FirstVersionReceipt.tla').read_bytes()).hexdigest(), results=results)
(a.output_root / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
print(json.dumps(summary, indent=2))
raise SystemExit(0 if summary['status'] == 'PASS' else 1)
