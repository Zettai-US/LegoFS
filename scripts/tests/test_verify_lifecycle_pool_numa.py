import importlib.util
from pathlib import Path
import struct
import sys
from unittest import mock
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
    struct.pack_into("<Q", prefix, 88, 0)
    struct.pack_into("<Q", prefix, 96, 25165824)
    return bytes(prefix)


class LifecyclePoolNumaTests(unittest.TestCase):
    def test_geometry_header_is_validated(self):
        geometry = MODULE.parse_pool_geometry(geometry_prefix(), 32 * 1024 * 1024)
        self.assertEqual(geometry["header_bytes"], 8192)
        self.assertEqual(geometry["data_bytes"], 25165824)
        self.assertEqual(geometry["descriptor_count"], 24)
        self.assertEqual(geometry["slot_size"], 0)

    def test_v7_geometry_covers_small_area_and_validates_checksum(self):
        with mock.patch.object(sys, "path", [str(SCRIPT.parent), *sys.path]):
            from run_lifecycle_io500 import make_packed_pool_geometry
            geometry = make_packed_pool_geometry(64 * 1024**2, 1024, 4)
            header = bytearray(184)
            struct.pack_into("<II", header, 0, MODULE.CXL_MAGIC, 7)
            struct.pack_into("<II", header, 16, 4096, 32)
            for offset, value in (
                (24, geometry.descriptor_count), (32, geometry.header_bytes),
                (40, geometry.data_bytes), (72, 4096), (80, 1024**2),
                (88, 0), (96, geometry.data_bytes),
                (104, geometry.publication_descriptor_offset), (112, 64),
                (120, geometry.publication_descriptor_count),
                (128, geometry.small_segment_count), (136, geometry.small_segment_bytes),
                (144, geometry.small_cell_count), (152, geometry.small_area_offset),
                (160, geometry.small_area_bytes), (168, geometry.general_data_offset),
                (176, geometry.format_checksum),
            ):
                struct.pack_into("<Q", header, offset, value)
            result = MODULE.parse_pool_geometry(header, geometry.file_bytes)
            self.assertEqual(result["required_bytes"], geometry.file_bytes)
            self.assertGreater(result["required_bytes"], result["header_bytes"] + result["data_bytes"])
            header[176] ^= 1
            with self.assertRaises(MODULE.PlacementError):
                MODULE.parse_pool_geometry(header, geometry.file_bytes)

    def test_control_region_wrong_node_also_rejects_whole_region(self):
        geometry = MODULE.parse_pool_geometry(geometry_prefix(), 32 * 1024 * 1024)
        geometry.update(pool_offset=4096, whole_region=True)
        result = MODULE.build_verdict(path=Path("/region"), geometry=geometry,
            resident_offsets=[-4096, 0, geometry["header_bytes"]], statuses=[0, 1, 1],
            expected_node=1, min_data_pages=1)
        self.assertFalse(result["accepted"])
        self.assertEqual(result["header_resident_pages"], 1)
        self.assertEqual(result["first_resident_file_offsets"][0], 0)

    def test_variable_geometry_keeps_extent_and_data_capacity_independent(self):
        prefix = bytearray(geometry_prefix())
        descriptor_count = 524288
        header_bytes = 50335744
        data_bytes = 2 * 1024 * 1024 * 1024
        struct.pack_into("<Q", prefix, 24, descriptor_count)
        struct.pack_into("<Q", prefix, 32, header_bytes)
        struct.pack_into("<Q", prefix, 40, data_bytes)
        struct.pack_into("<Q", prefix, 96, data_bytes)
        geometry = MODULE.parse_pool_geometry(prefix, header_bytes + data_bytes)
        self.assertEqual(geometry["descriptor_count"], descriptor_count)
        self.assertEqual(geometry["logical_data_bytes"], data_bytes)

    def test_fixed_slot_geometry_still_requires_matching_logical_capacity(self):
        prefix = bytearray(geometry_prefix())
        struct.pack_into("<I", prefix, 4, 5)
        struct.pack_into("<Q", prefix, 88, 1024 * 1024)
        struct.pack_into("<Q", prefix, 96, 23 * 1024 * 1024)
        with self.assertRaisesRegex(
            MODULE.PlacementError, "descriptor count does not match logical capacity"
        ):
            MODULE.parse_pool_geometry(prefix, 32 * 1024 * 1024)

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

    def test_pool_window_may_start_inside_a_larger_shared_region(self):
        window = MODULE.validate_pool_window(
            file_size=3 * 4096,
            pool_offset=4096,
            pool_length=2 * 4096,
            page_size=4096,
        )
        self.assertEqual(window, (4096, 8192))
        for offset, length in ((-1, 4096), (1, 4096), (4096, 0), (8192, 8192)):
            with self.subTest(offset=offset, length=length):
                with self.assertRaises(MODULE.PlacementError):
                    MODULE.validate_pool_window(3 * 4096, offset, length, 4096)

    def test_verdict_reports_relative_and_absolute_resident_offsets(self):
        geometry = MODULE.parse_pool_geometry(geometry_prefix(), 32 * 1024 * 1024)
        geometry.update(
            {
                "pool_offset": 4096,
                "pool_length": 32 * 1024 * 1024,
                "region_file_size": 32 * 1024 * 1024 + 4096,
            }
        )
        verdict = MODULE.build_verdict(
            path=Path("/region"),
            geometry=geometry,
            resident_offsets=[0, geometry["header_bytes"]],
            statuses=[1, 1],
            expected_node=1,
            min_data_pages=1,
        )
        self.assertEqual(verdict["first_resident_offsets"], [0, 8192])
        self.assertEqual(verdict["first_resident_file_offsets"], [4096, 12288])


if __name__ == "__main__":
    unittest.main()
