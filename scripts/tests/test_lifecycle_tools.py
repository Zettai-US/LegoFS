#!/usr/bin/env python3

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


REPO = Path(__file__).resolve().parents[2]
CHECKER = REPO / "scripts" / "check_lifecycle_trace.py"
RENDERER = REPO / "scripts" / "render_lifecycle_trace.py"
CONTRACT = REPO / "models" / "direct-final-lifecycle" / "lifecycle-contract.json"


def event(seq: int, before: str, after: str, name: str, **overrides):
    value = {
        "schema_version": "legofs.lifecycle.v1",
        "run_id": "tool-test",
        "seq": seq,
        "monotonic_ns": seq,
        "actor": "client-7",
        "host": "test",
        "pid": 1,
        "op_id": 1,
        "file_id": 1,
        "logical_range": "0:4",
        "layout_epoch": 1 if after != "Published" else 2,
        "extent_id": 1,
        "extent_generation": 1,
        "owner": 7 if after != "Published" else 0,
        "lease_id": "extent-1-1",
        "lease_epoch": 1,
        "state_from": before,
        "state_to": after,
        "wal_lsn": 0,
        "snapshot_lsn": 0,
        "fault_point": "",
        "fault_seed": 0,
        "fault_trigger_limit": 0,
        "result": "success" if after == "Published" else "pending",
        "error": "",
        "checksum": "0000000000000001",
        "persist_state": "persisted" if seq >= 4 else "not_persisted",
        "committed": seq >= 5,
        "published": after == "Published",
        "fenced": after == "Published",
        "event": name,
    }
    value.update(overrides)
    return value


class LifecycleToolsTest(unittest.TestCase):
    def run_checker(self, root: Path, trace: Path) -> subprocess.CompletedProcess:
        return subprocess.run(
            [
                sys.executable,
                str(CHECKER),
                "--trace",
                str(trace),
                "--contract",
                str(CONTRACT),
                "--output",
                str(root / "invariants.json"),
                "--counterexample",
                str(root / "counterexample.txt"),
            ],
            check=False,
        )

    def write_trace(self, path: Path, *, mutant: bool = False) -> None:
        events = [
            event(1, "Free", "Reserved", "reserve"),
            event(2, "Reserved", "Prepared", "prepare"),
            event(3, "Prepared", "Writing", "store"),
            event(4, "Writing", "Writing", "persist"),
            event(5, "Writing", "Committed", "commit"),
            event(
                6,
                "Committed",
                "Published",
                "publish",
                persist_state="not_persisted" if mutant else "persisted",
            ),
            event(7, "Published", "Published", "read", result="success"),
        ]
        path.write_text(
            "".join(json.dumps(item, sort_keys=True) + "\n" for item in events),
            encoding="utf-8",
        )

    def test_checker_accepts_refinement_and_renderer_uses_same_trace(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            trace = root / "trace.jsonl"
            self.write_trace(trace)
            check = self.run_checker(root, trace)
            self.assertEqual(check.returncode, 0)
            self.assertEqual(
                json.loads((root / "invariants.json").read_text())["verdict"], "passed"
            )
            render = subprocess.run(
                [
                    sys.executable,
                    str(RENDERER),
                    "--trace",
                    str(trace),
                    "--output-dir",
                    str(root),
                ],
                check=False,
            )
            self.assertEqual(render.returncode, 0)
            for name in ("timeline.html", "extent-map.html", "recovery-cut.html"):
                contents = (root / name).read_text(encoding="utf-8")
                self.assertIn("legofs.lifecycle.v1", contents)
                self.assertNotIn("https://", contents)

    def test_publish_before_persist_mutant_is_rejected_with_counterexample(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            trace = root / "trace.jsonl"
            self.write_trace(trace, mutant=True)
            check = self.run_checker(root, trace)
            self.assertEqual(check.returncode, 2)
            verdict = json.loads((root / "invariants.json").read_text())
            self.assertEqual(verdict["verdict"], "failed")
            self.assertEqual(verdict["first_failure_seq"], 6)
            self.assertIn(
                "published_implies_committed_and_persisted",
                (root / "counterexample.txt").read_text(),
            )

    def test_direct_grant_and_trusted_seal_are_accepted(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            trace = root / "trace.jsonl"
            events = [
                event(1, "Free", "Reserved", "reserve"),
                event(2, "Reserved", "Prepared", "prepare"),
                event(
                    3,
                    "Prepared",
                    "Prepared",
                    "grant_direct",
                    persist_state="not_persisted",
                    fenced=False,
                ),
                event(
                    4,
                    "Prepared",
                    "Writing",
                    "store_direct",
                    persist_state="not_persisted",
                    fenced=True,
                ),
                event(5, "Writing", "Writing", "persist", fenced=True),
                event(6, "Writing", "Committed", "commit", fenced=True),
                event(7, "Committed", "Published", "publish"),
                event(8, "Published", "Published", "read", result="success"),
            ]
            trace.write_text(
                "".join(json.dumps(item, sort_keys=True) + "\n" for item in events),
                encoding="utf-8",
            )
            self.assertEqual(self.run_checker(root, trace).returncode, 0)

    def test_direct_seal_without_trusted_fence_is_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            trace = root / "trace.jsonl"
            events = [
                event(1, "Free", "Reserved", "reserve"),
                event(2, "Reserved", "Prepared", "prepare"),
                event(
                    3,
                    "Prepared",
                    "Prepared",
                    "grant_direct",
                    persist_state="not_persisted",
                    fenced=False,
                ),
                event(
                    4,
                    "Prepared",
                    "Writing",
                    "store_direct",
                    persist_state="not_persisted",
                    fenced=False,
                ),
            ]
            trace.write_text(
                "".join(json.dumps(item, sort_keys=True) + "\n" for item in events),
                encoding="utf-8",
            )
            self.assertEqual(self.run_checker(root, trace).returncode, 2)
            self.assertIn(
                "direct_seal_requires_grant_and_trusted_fence",
                (root / "counterexample.txt").read_text(),
            )

    def test_unfenced_quarantine_cannot_become_free(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            trace = root / "trace.jsonl"
            events = [
                event(1, "Free", "Reserved", "reserve"),
                event(
                    2,
                    "Reserved",
                    "Quarantined",
                    "abort",
                    fenced=False,
                    owner=7,
                ),
                event(
                    3,
                    "Quarantined",
                    "Free",
                    "reclaim",
                    owner=0,
                    committed=False,
                    published=False,
                    fenced=True,
                    result="success",
                ),
            ]
            trace.write_text(
                "".join(json.dumps(item, sort_keys=True) + "\n" for item in events),
                encoding="utf-8",
            )
            self.assertEqual(self.run_checker(root, trace).returncode, 2)
            verdict = json.loads((root / "invariants.json").read_text())
            self.assertEqual(verdict["first_failure_seq"], 3)
            self.assertIn(
                "reuse_requires_fenced_quarantine",
                (root / "counterexample.txt").read_text(),
            )

    def test_destructive_anchor_cannot_leave_published_layout(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            trace = root / "trace.jsonl"
            self.write_trace(trace)
            events = [json.loads(line) for line in trace.read_text().splitlines()]
            events.append(
                event(
                    8,
                    "Free",
                    "Free",
                    "truncate",
                    op_id=0,
                    extent_id=0,
                    extent_generation=0,
                    layout_epoch=2,
                    lease_id="",
                    owner=0,
                    committed=False,
                    published=False,
                    fenced=True,
                    result="success",
                )
            )
            trace.write_text(
                "".join(json.dumps(item, sort_keys=True) + "\n" for item in events),
                encoding="utf-8",
            )
            self.assertEqual(self.run_checker(root, trace).returncode, 2)
            verdict = json.loads((root / "invariants.json").read_text())
            self.assertEqual(verdict["first_failure_seq"], 8)
            self.assertIn(
                "destructive_transition_removes_live_layout",
                (root / "counterexample.txt").read_text(),
            )


if __name__ == "__main__":
    unittest.main()
