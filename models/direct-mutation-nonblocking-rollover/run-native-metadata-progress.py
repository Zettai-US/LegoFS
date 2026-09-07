#!/usr/bin/env python3
"""Check physical terminal credits and the immutable root publication cut."""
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
    ('credit', 'TerminalRecordCredit', 'none', '', None),
    ('create-pair', 'TerminalRecordCredit', 'create-pair', '', 'Invariant ReservedTerminalFits is violated'),
    ('terminal-reservation', 'TerminalRecordCredit', 'terminal-reservation', '', 'Invariant ReservedTerminalFits is violated'),
    ('stable-key', 'RootVisibilityCut', 'none', 'A', None),
    ('changing-key', 'RootVisibilityCut', 'none', 'B', None),
    ('odd-window', 'RootVisibilityCut', 'odd-window', 'A', 'Temporal properties were violated'),
    ('future-guard', 'RootVisibilityCut', 'future-guard', 'B', 'Invariant NoFutureRecord is violated'),
    ('final-cut', 'RootVisibilityCut', 'final-cut', 'A', 'Invariant ConsistentCut is violated'),
    ('retirement-collision', 'RetirementCollision', 'none', '', None),
    ('retirement-error', 'RetirementCollision', 'typed-pending', '', 'Invariant NoProtocolError is violated'),
    ('retirement-rollback', 'RetirementCollision', 'local-rollback', '', 'Temporal properties were violated'),
]
results = []
for label, model, removed, key, expected in cases:
    out = (a.output_root / label).resolve()
    out.mkdir(parents=True, exist_ok=False)
    cfg = out / 'model.cfg'
    if model == 'TerminalRecordCredit':
        checks = 'INVARIANT PhysicalBound\nINVARIANT ReservedTerminalFits\nINVARIANT NoStrandedOpen\nPROPERTY AllOpenedCanClose\n'
    elif model == 'RetirementCollision':
        checks = 'INVARIANT NoProtocolError\nINVARIANT NoClaimAgainstPeer\nPROPERTY Completes\n'
    else:
        checks = f'CONSTANT ReadKey = "{key}"\nINVARIANT NoFutureRecord\nINVARIANT ConsistentCut\nPROPERTY Completes\n'
    cfg.write_text(f'SPECIFICATION Spec\nCONSTANT Removed = "{removed}"\n' + checks + 'CHECK_DEADLOCK FALSE\n')
    command = ['java', '-cp', str(a.jar.resolve()), 'tlc2.TLC', '-workers', '4', '-config', str(cfg), '-metadir', str(out / 'states'), model + '.tla']
    run = subprocess.run(command, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    (out / 'tlc.log').write_text(run.stdout)
    passed = run.returncode == 0 if expected is None else run.returncode != 0 and expected in run.stdout
    results.append(dict(label=label, model=model, model_sha256=hashlib.sha256((ROOT / (model + '.tla')).read_bytes()).hexdigest(), expected=expected, rc=run.returncode, passed=passed, command=command))
summary = dict(status='PASS' if all(r['passed'] for r in results) else 'FAIL', results=results)
(a.output_root / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
print(json.dumps(summary, indent=2))
raise SystemExit(0 if summary['status'] == 'PASS' else 1)
