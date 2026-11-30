#!/usr/bin/env python3
"""Verify resident NUMA pages in an actual lifecycle CXL pool."""

from __future__ import annotations

import argparse
import ctypes
import ctypes.util
import json
import mmap
import os
from pathlib import Path
import struct
import sys
from typing import Any, Iterable


CXL_MAGIC = 0xBADF5C01
CXL_VERSION = 6
SUPPORTED_CXL_VERSIONS = (2, 3, 4, 5, 6, 7)
SUPERBLOCK_BYTES = 4096
GEOMETRY_BYTES = 104


class PlacementError(RuntimeError):
    pass


def evaluate_statuses(statuses: Iterable[int], expected_node: int) -> dict[str, Any]:
    values = list(statuses)
    nodes: dict[str, int] = {}
    errors: dict[str, int] = {}
    for status in values:
        if status < 0:
            key = str(-status)
            errors[key] = errors.get(key, 0) + 1
        else:
            key = str(status)
            nodes[key] = nodes.get(key, 0) + 1
    wrong = {node: count for node, count in nodes.items() if int(node) != expected_node}
    return {
        "queried_pages": len(values),
        "nodes": nodes,
        "query_errors": errors,
        "expected_node": expected_node,
        "wrong_nodes": wrong,
        "accepted": bool(values) and not errors and not wrong,
    }


def parse_pool_geometry(prefix: bytes, file_size: int) -> dict[str, int]:
    if len(prefix) < GEOMETRY_BYTES:
        raise PlacementError("lifecycle pool is too short for its geometry header")
    magic, version = struct.unpack_from("<II", prefix, 0)
    page_size, descriptor_size = struct.unpack_from("<II", prefix, 16)
    descriptor_count = struct.unpack_from("<Q", prefix, 24)[0]
    header_bytes = struct.unpack_from("<Q", prefix, 32)[0]
    data_bytes = struct.unpack_from("<Q", prefix, 40)[0]
    if magic != CXL_MAGIC:
        raise PlacementError(f"unexpected lifecycle pool magic 0x{magic:08x}")
    if version not in SUPPORTED_CXL_VERSIONS:
        raise PlacementError(f"unexpected lifecycle pool version {version}")
    if page_size != 4096:
        raise PlacementError(f"unexpected lifecycle extent page size {page_size}")
    if descriptor_size != 32:
        raise PlacementError(f"unexpected extent descriptor size {descriptor_size}")
    if header_bytes < SUPERBLOCK_BYTES or header_bytes % page_size:
        raise PlacementError(f"invalid lifecycle pool header size {header_bytes}")
    if data_bytes == 0 or data_bytes % page_size:
        raise PlacementError(f"invalid lifecycle pool data size {data_bytes}")
    map_alignment = page_size
    logical_block_size = 1024 * 1024
    slot_size = page_size
    logical_data_bytes = data_bytes
    if version == 2:
        if descriptor_count != data_bytes // page_size:
            raise PlacementError("descriptor count does not match lifecycle data pages")
    else:
        map_alignment = struct.unpack_from("<Q", prefix, 72)[0]
        logical_block_size = struct.unpack_from("<Q", prefix, 80)[0]
        slot_size = struct.unpack_from("<Q", prefix, 88)[0]
        logical_data_bytes = struct.unpack_from("<Q", prefix, 96)[0]
        if (
            map_alignment < page_size
            or map_alignment & (map_alignment - 1)
            or map_alignment % page_size
        ):
            raise PlacementError(f"invalid lifecycle map alignment {map_alignment}")
        if header_bytes % map_alignment:
            raise PlacementError("lifecycle header is not mapping-aligned")
        if version in (6, 7):
            if slot_size != 0:
                raise PlacementError("variable lifecycle layout has a fixed slot size")
            if data_bytes != logical_data_bytes:
                raise PlacementError("variable lifecycle physical/logical capacity differs")
        else:
            if slot_size < logical_block_size or slot_size % map_alignment:
                raise PlacementError("invalid aligned lifecycle slot size")
            if descriptor_count * slot_size != data_bytes:
                raise PlacementError("descriptor count does not match lifecycle slots")
            if descriptor_count * logical_block_size != logical_data_bytes:
                raise PlacementError("descriptor count does not match logical capacity")
    required_bytes = header_bytes + data_bytes
    if version == 7:
        if len(prefix) < 184:
            raise PlacementError("packed lifecycle pool header is truncated")
        # Share the current runner's v7 geometry and checksum validation.
        from run_lifecycle_io500 import partition_pool_geometry, decode_pool_header, RunnerError
        small_area_bytes = struct.unpack_from("<Q", prefix, 160)[0]
        segment_count = struct.unpack_from("<Q", prefix, 128)[0]
        required_bytes += small_area_bytes
        if not segment_count:
            raise PlacementError("packed lifecycle pool has no small segments")
        try:
            packed = partition_pool_geometry(required_bytes, descriptor_count, small_segment_count=segment_count)
            decode_pool_header(prefix, required_bytes, packed)
        except RunnerError as error:
            raise PlacementError(str(error)) from error
    if required_bytes > file_size:
        raise PlacementError(
            f"pool file is {file_size} bytes but geometry requires {required_bytes}"
        )
    return {
        "magic": magic,
        "version": version,
        "page_size": page_size,
        "descriptor_size": descriptor_size,
        "descriptor_count": descriptor_count,
        "header_bytes": header_bytes,
        "data_bytes": data_bytes,
        "map_alignment": map_alignment,
        "logical_block_size": logical_block_size,
        "slot_size": slot_size,
        "logical_data_bytes": logical_data_bytes,
        "required_bytes": required_bytes,
        "file_size": file_size,
    }


def validate_pool_window(
    file_size: int, pool_offset: int, pool_length: int | None, page_size: int
) -> tuple[int, int]:
    if file_size <= 0 or page_size <= 0:
        raise PlacementError("pool file and host page size must be positive")
    if pool_offset < 0 or pool_offset % page_size:
        raise PlacementError("pool offset must be a nonnegative page multiple")
    effective_length = file_size - pool_offset if pool_length is None else pool_length
    if effective_length <= 0 or effective_length % page_size:
        raise PlacementError("pool length must be a positive page multiple")
    pool_end = pool_offset + effective_length
    if pool_end > file_size:
        raise PlacementError("pool window extends beyond the shared region file")
    return pool_offset, effective_length


def linux_libraries() -> tuple[ctypes.CDLL, ctypes.CDLL]:
    libc = ctypes.CDLL(None, use_errno=True)
    if not hasattr(libc, "mincore"):
        raise PlacementError("mincore is unavailable on this platform")
    libc.mincore.argtypes = [
        ctypes.c_void_p,
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_ubyte),
    ]
    libc.mincore.restype = ctypes.c_int
    numa_name = ctypes.util.find_library("numa") or "libnuma.so.1"
    try:
        numa = ctypes.CDLL(numa_name, use_errno=True)
    except OSError as error:
        raise PlacementError(f"libnuma is unavailable: {error}") from error
    if not hasattr(numa, "move_pages"):
        raise PlacementError("libnuma move_pages is unavailable on this platform")
    numa.move_pages.argtypes = [
        ctypes.c_int,
        ctypes.c_ulong,
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_int),
        ctypes.c_int,
    ]
    numa.move_pages.restype = ctypes.c_int
    return libc, numa


def query_mapping(
    libc: ctypes.CDLL,
    numa: ctypes.CDLL,
    mapping: mmap.mmap,
    length: int,
    page_size: int,
) -> tuple[list[int], list[int]]:
    address = ctypes.addressof(ctypes.c_char.from_buffer(mapping))
    page_count = (length + page_size - 1) // page_size
    vector = (ctypes.c_ubyte * page_count)()
    if libc.mincore(ctypes.c_void_p(address), length, vector) != 0:
        code = ctypes.get_errno()
        raise PlacementError(f"mincore failed: {os.strerror(code)} ({code})")
    resident = [index for index in range(page_count) if vector[index] & 1]
    if not resident:
        return [], []

    # Read only pages already reported resident so the measurement does not
    # instantiate untouched pool ranges on the verifier's NUMA node.
    for index in resident:
        _ = mapping[min(index * page_size, length - 1)]
    pages = (ctypes.c_void_p * len(resident))(
        *(ctypes.c_void_p(address + index * page_size) for index in resident)
    )
    statuses = (ctypes.c_int * len(resident))()
    rc = numa.move_pages(0, len(resident), pages, None, statuses, 0)
    if rc != 0:
        code = ctypes.get_errno()
        raise PlacementError(f"move_pages query failed: {os.strerror(code)} ({code})")
    return resident, list(statuses)


def query_pool(
    path: Path,
    max_pages: int,
    pool_offset: int = 0,
    pool_length: int | None = None,
    whole_region: bool = False,
) -> tuple[dict[str, int], list[int], list[int]]:
    if not path.is_file() or path.is_symlink():
        raise PlacementError(f"lifecycle pool is not a regular file: {path}")
    file_size = path.stat().st_size
    page_size = os.sysconf("SC_PAGE_SIZE")
    pool_offset, pool_length = validate_pool_window(
        file_size, pool_offset, pool_length, page_size
    )
    with path.open("rb", buffering=0) as source:
        source.seek(pool_offset)
        geometry = parse_pool_geometry(source.read(184), pool_length)
    geometry.update(
        {
            "pool_offset": pool_offset,
            "pool_length": pool_length,
            "region_file_size": file_size,
            "whole_region": whole_region,
        }
    )

    if page_size != geometry["page_size"]:
        raise PlacementError(
            f"host page size {page_size} does not match lifecycle extent page size "
            f"{geometry['page_size']}"
        )
    libc, numa = linux_libraries()
    statuses: list[int] = []
    resident_offsets: list[int] = []
    fd = os.open(path, os.O_RDWR)
    try:
        chunk_bytes = max_pages * page_size
        query_start = 0 if whole_region else pool_offset
        query_length = file_size if whole_region else pool_length
        for offset in range(0, query_length, chunk_bytes):
            length = min(chunk_bytes, query_length - offset)
            mapping = mmap.mmap(
                fd,
                length,
                flags=mmap.MAP_SHARED,
                prot=mmap.PROT_READ | mmap.PROT_WRITE,
                offset=query_start + offset,
            )
            try:
                resident, chunk_status = query_mapping(
                    libc, numa, mapping, length, page_size
                )
                resident_offsets.extend(query_start + offset + index * page_size - pool_offset for index in resident)
                statuses.extend(chunk_status)
            finally:
                mapping.close()
    finally:
        os.close(fd)
    return geometry, resident_offsets, statuses


def build_verdict(
    *,
    path: Path,
    geometry: dict[str, int],
    resident_offsets: list[int],
    statuses: list[int],
    expected_node: int,
    min_data_pages: int,
) -> dict[str, Any]:
    verdict = evaluate_statuses(statuses, expected_node)
    header_pages = sum(0 <= offset < geometry["header_bytes"] for offset in resident_offsets)
    data_pages = sum(
        geometry["header_bytes"] <= offset < geometry["required_bytes"]
        for offset in resident_offsets
    )
    verdict["accepted"] = (
        verdict["accepted"] and header_pages >= 1 and data_pages >= min_data_pages
    )
    verdict.update(
        {
            "schema_version": "legofs.lifecycle.pool-numa-placement.v1",
            "path": str(path),
            "geometry": geometry,
            "page_size": os.sysconf("SC_PAGE_SIZE"),
            "resident_bytes": len(statuses) * os.sysconf("SC_PAGE_SIZE"),
            "header_resident_pages": header_pages,
            "data_resident_pages": data_pages,
            "minimum_data_pages": min_data_pages,
            "first_resident_offsets": resident_offsets[:64],
            "first_resident_file_offsets": [
                geometry.get("pool_offset", 0) + offset
                for offset in resident_offsets[:64]
            ],
        }
    )
    return verdict


def verify_pool(
    path: Path,
    expected_node: int,
    min_data_pages: int = 1,
    max_pages: int = 16384,
    pool_offset: int = 0,
    pool_length: int | None = None,
    whole_region: bool = False,
) -> dict[str, Any]:
    geometry, resident_offsets, statuses = query_pool(
        path, max_pages, pool_offset, pool_length, whole_region
    )
    return build_verdict(
        path=path,
        geometry=geometry,
        resident_offsets=resident_offsets,
        statuses=statuses,
        expected_node=expected_node,
        min_data_pages=min_data_pages,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", required=True)
    parser.add_argument("--expected-node", type=int, required=True)
    parser.add_argument("--min-data-pages", type=int, default=1)
    parser.add_argument("--max-pages", type=int, default=16384)
    parser.add_argument("--pool-offset", type=int, default=0)
    parser.add_argument("--pool-length", type=int)
    parser.add_argument("--whole-region", action="store_true")
    parser.add_argument("--output")
    args = parser.parse_args(argv)
    if args.expected_node < 0:
        raise PlacementError("--expected-node must be non-negative")
    if args.min_data_pages < 1 or args.max_pages < 1:
        raise PlacementError("page bounds must be positive")
    result = verify_pool(
        Path(args.pool).resolve(),
        args.expected_node,
        args.min_data_pages,
        args.max_pages,
        args.pool_offset,
        args.pool_length,
        args.whole_region,
    )
    text = json.dumps(result, indent=2, sort_keys=True) + "\n"
    if args.output:
        Path(args.output).write_text(text, encoding="utf-8")
    else:
        print(text, end="")
    return 0 if result["accepted"] else 2


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except PlacementError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        raise SystemExit(2)
