import importlib.util
from pathlib import Path
import struct
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "verify_lifecycle_pool_numa.py"
SPEC = importlib.util.spec_from_file_location("verify_lifecycle_pool_numa", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


def geometry_prefix() -> bytes:
    prefix = bytearray(MODULE.GEOMETRY_BYTES)
    struct.pack_into("<II", prefix, 0, MODULE.CXL_MAGIC, MODULE.CXL_VERSION)
    struct.pack_into("<II", prefix, 16, 4096, 32)
    struct.pack_into("<Q", prefix, 24, 24)
    struct.pack_into("<Q", prefix, 32, 8192)
    struct.pack_into("<Q", prefix, 40, 25165824)
    struct.pack_into("<Q", prefix, 72, 4096)
    struct.pack_into("<Q", prefix, 80, 1048576)
    struct.pack_into("<Q", prefix, 88, 1048576)
    struct.pack_into("<Q", prefix, 96, 25165824)
    return bytes(prefix)


class LifecyclePoolNumaTests(unittest.TestCase):
    def test_geometry_header_is_validated(self):
        geometry = MODULE.parse_pool_geometry(geometry_prefix(), 32 * 1024 * 1024)
        self.assertEqual(geometry["header_bytes"], 8192)
        self.assertEqual(geometry["data_bytes"], 25165824)
        self.assertEqual(geometry["descriptor_count"], 24)
        self.assertEqual(geometry["slot_size"], 1048576)

    def test_geometry_rejects_wrong_magic(self):
        prefix = bytearray(geometry_prefix())
        struct.pack_into("<I", prefix, 0, 0)
        with self.assertRaises(MODULE.PlacementError):
            MODULE.parse_pool_geometry(bytes(prefix), 32 * 1024 * 1024)

    def test_status_verdict_rejects_wrong_node_and_query_error(self):
        self.assertTrue(MODULE.evaluate_statuses([4, 4], 4)["accepted"])
        self.assertFalse(MODULE.evaluate_statuses([4, 0], 4)["accepted"])
        self.assertFalse(MODULE.evaluate_statuses([4, -2], 4)["accepted"])

    def test_pool_verdict_requires_header_and_data_pages(self):
        geometry = MODULE.parse_pool_geometry(geometry_prefix(), 32 * 1024 * 1024)
        accepted = MODULE.build_verdict(
            path=Path("/pool"),
            geometry=geometry,
            resident_offsets=[0, geometry["header_bytes"]],
            statuses=[4, 4],
            expected_node=4,
            min_data_pages=1,
        )
        self.assertTrue(accepted["accepted"])
        missing_data = MODULE.build_verdict(
            path=Path("/pool"),
            geometry=geometry,
            resident_offsets=[0],
            statuses=[4],
            expected_node=4,
            min_data_pages=1,
        )
        self.assertFalse(missing_data["accepted"])


if __name__ == "__main__":
    unittest.main()
