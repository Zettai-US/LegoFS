#!/usr/bin/env python3

import json
import unittest

from normalize_counterexample import causal_minimize, extract_records, find_violation


def record(seq, event, state_from, state_to, *, fault="", extent=2, op=1):
    return {
        "schema_version": "legofs.lifecycle.v1",
        "run_id": "test",
        "seq": seq,
        "monotonic_ns": seq,
        "actor": "client-1",
        "host": "model",
        "pid": 0,
        "op_id": op,
        "file_id": 1,
        "logical_range": "4096:4096",
        "layout_epoch": 1,
        "extent_id": extent,
        "extent_generation": 1,
        "owner": 1,
        "lease_id": "extent-2",
        "lease_epoch": 1,
        "state_from": state_from,
        "state_to": state_to,
        "wal_lsn": 0,
        "snapshot_lsn": 0,
        "fault_point": fault,
        "result": "success" if event == "publish" else "pending",
        "error": "",
        "checksum": "abstract",
        "persist_state": "not_persisted",
        "event": event,
    }


class CounterexampleNormalizerTests(unittest.TestCase):
    def test_extract_and_minimize_removes_noise_and_duplicate(self):
        records = [
            record(1, "reserve", "Free", "Reserved"),
            record(2, "server_crash", "Free", "Free", extent=0, op=0),
            record(3, "prepare", "Reserved", "Prepared"),
            record(4, "duplicate_prepare", "Prepared", "Prepared"),
            record(5, "store", "Prepared", "Writing"),
            record(6, "commit", "Writing", "Committed"),
            record(
                7,
                "publish",
                "Committed",
                "Published",
                fault="mutant_publish_before_persist",
            ),
        ]
        text = "\n".join(f"<PrintLog> TRACE_JSON {json.dumps(item)}" for item in records)
        extracted = extract_records(text)
        violation = find_violation(extracted, "mutant_publish_before_persist")
        minimized = causal_minimize(extracted, violation)
        self.assertEqual(
            [item["event"] for item in minimized],
            ["reserve", "prepare", "store", "commit", "publish"],
        )
        self.assertEqual([item["seq"] for item in minimized], [1, 2, 3, 4, 5])
        self.assertEqual([item["source_seq"] for item in minimized], [1, 3, 5, 6, 7])

    def test_missing_fault_is_rejected(self):
        records = [record(1, "reserve", "Free", "Reserved")]
        with self.assertRaisesRegex(ValueError, "not found"):
            find_violation(records, "mutant_publish_before_persist")


if __name__ == "__main__":
    unittest.main()
