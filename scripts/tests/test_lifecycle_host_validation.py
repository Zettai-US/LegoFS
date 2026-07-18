import argparse
import importlib.util
from pathlib import Path
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "run_lifecycle_host_validation.py"
SPEC = importlib.util.spec_from_file_location("run_lifecycle_host_validation", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


def accepted_summary():
    return {
        "schema_version": "badfs.lifecycle.multiclient-history.v1",
        "verdict": "accepted",
        "owners": {"0": 10001, "1": 20002},
        "pool_size": 32 * 1024 * 1024,
        "max_extents": 24,
        "cases": [{"name": name} for name in sorted(MODULE.EXPECTED_CASES)],
        "direct_owners": [10001, 20002],
        "direct_grants": 16,
        "direct_stores": 16,
        "final_audit": {
            "pending_operations": 0,
            "reusable_extents": 0,
            "backend_live_extents": 16,
        },
    }


class LifecycleHostValidationTests(unittest.TestCase):
    def test_summary_accepts_frozen_two_owner_contract(self):
        MODULE.validate_generator_summary(accepted_summary())

    def test_summary_rejects_reuse_or_missing_case(self):
        reused = accepted_summary()
        reused["final_audit"]["reusable_extents"] = 1
        with self.assertRaises(MODULE.ValidationError):
            MODULE.validate_generator_summary(reused)
        missing = accepted_summary()
        missing["cases"].pop()
        with self.assertRaises(MODULE.ValidationError):
            MODULE.validate_generator_summary(missing)

    def test_ras_delta_requires_no_new_lines_or_counter_change(self):
        before = {"kernel_lines": ["old"], "edac": {"ce": 4}}
        self.assertTrue(MODULE.ras_delta(before, before)["accepted"])
        after_line = {"kernel_lines": ["old", "new"], "edac": {"ce": 4}}
        self.assertFalse(MODULE.ras_delta(before, after_line)["accepted"])
        after_count = {"kernel_lines": ["old"], "edac": {"ce": 5}}
        self.assertFalse(MODULE.ras_delta(before, after_count)["accepted"])

    def test_generator_command_applies_explicit_numa_policy(self):
        command = MODULE.generator_command(Path("/bin/generator"), Path("/dev/shm/run"), 0, 4)
        self.assertEqual(
            command[:5],
            ["numactl", "--cpunodebind=0", "--membind=4", "--", "/bin/generator"],
        )
        self.assertEqual(command[-2:], ["--output-dir", "/dev/shm/run"])

    def test_non_numa_host_may_omit_memory_inventory(self):
        status = "Name:\tpython\nCpus_allowed_list:\t0-7\n"
        self.assertEqual(MODULE.optional_status_list(status, "Cpus_allowed_list"), set(range(8)))
        self.assertIsNone(MODULE.optional_status_list(status, "Mems_allowed_list"))

    def test_native_paths_must_be_fresh_strict_descendants(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            run, bundle, allowed = MODULE.validate_paths(
                "native-riscv64", root / "run", root / "bundle", root
            )
            self.assertEqual(run, (root / "run").resolve())
            self.assertEqual(bundle, (root / "bundle").resolve())
            self.assertEqual(allowed, root.resolve())
            with self.assertRaises(MODULE.ValidationError):
                MODULE.validate_paths("native-riscv64", root, root / "bundle", root)


if __name__ == "__main__":
    unittest.main()
