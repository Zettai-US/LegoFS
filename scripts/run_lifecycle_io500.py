#!/usr/bin/env python3
"""Run one bounded IO500 workload through the explicit lifecycle POSIX route."""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import configparser
import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import hashlib
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import time
from typing import Any, Iterable
import uuid


MIB = 1024 * 1024
GIB = 1024 * MIB
EXTENT_PAGE_BYTES = 4096
EXTENT_DESCRIPTOR_BYTES = 32
PUBLICATION_DESCRIPTOR_BYTES = 64
POOL_SUPERBLOCK_BYTES = 4096
POOL_LAYOUT_VERSION = 6
PACKED_POOL_LAYOUT_VERSION = 7
DEFAULT_CXL_MAP_ALIGNMENT = 4096
SMALL_CELL_BYTES = 4096
MIN_SMALL_SEGMENT_BYTES = 2 * MIB
DEFAULT_POOL_DATA_GIB = 2
# Layout v6 keeps byte capacity and descriptor capacity independent. The
# default descriptor bound still covers every 4 KiB page in the 2 GiB
# development pool, while larger performance pools need not grow the header.
DEFAULT_LIFECYCLE_MAX_EXTENTS = 524_288
DEFAULT_WRITE_ARENA_SLOTS = 64
DEFAULT_READ_CACHE_ENTRIES = 2048
DEFAULT_RUNNER_WATCHDOG_SECONDS = 12 * 60 * 60
MAX_MPI_RANKS = 256
DEFAULT_REGION_SIZE_GIB = 64
DEFAULT_SERVING_MAX_CLIENTS = 64
# A clean lifecycle snapshot for the configured 524,288-extent pool is about
# 55 MiB before workload-specific retained state.  Multi-rank capacity runs
# legitimately cross the old 64-MiB artifact-copy guard even after their WAL
# is checkpointed.  Keep a finite bound large enough for the full configured
# state while still rejecting a runaway or unrelated file.
MAX_SERVER_STATE_ARTIFACT_BYTES = 256 * MIB
CXL_ROLE_SEPARATED_CONTROL_LANES = 20
CXL_DIAGNOSTIC_LANES = 3
CONFIG_SOURCE = Path(__file__).with_name("lifecycle-io500-all-bounded.ini")
FIND_VALID_CONFIG_SOURCE = Path(__file__).with_name(
    "lifecycle-io500-find-valid-bounded.ini"
)
CAPACITY_SAFE_5S_CONFIG_SOURCE = Path(__file__).with_name(
    "lifecycle-io500-capacity-safe-5s.ini"
)
CAPACITY_SAFE_CONFIG_SOURCE = Path(__file__).with_name(
    "lifecycle-io500-capacity-safe-20s.ini"
)
OFFICIAL_CONFIG_SOURCE = Path(__file__).with_name(
    "lifecycle-io500-official-300s.ini"
)
DIRECTORY_SMOKE_SOURCE = Path(__file__).with_name("posix_directory_smoke.py")
IO500_VERSION = "io500-isc26_v2"
RUN_SCHEMA = "legofs.lifecycle.io500-run.v1"
OWNERSHIP_SCHEMA = "legofs.lifecycle.io500-ownership.v1"
INSPECTION_PREFIX = "legofs_lifecycle_inspection "
EXPECTED_TASKS = (
    "ior-easy-write",
    "ior-rnd4K-write",
    "mdtest-easy-write",
    "ior-rnd1MB-write",
    "mdworkbench-create",
    "find-easy",
    "ior-hard-write",
    "mdtest-hard-write",
    "find",
    "ior-rnd4K-read",
    "ior-rnd1MB-read",
    "find-hard",
    "mdworkbench-bench",
    "ior-easy-read",
    "mdtest-easy-stat",
    "ior-hard-read",
    "mdtest-hard-stat",
    "mdworkbench-delete",
    "mdtest-easy-delete",
    "mdtest-hard-read",
    "mdtest-hard-delete",
    "ior-rnd4K-easy-read",
)
FIND_TASKS = ("find-easy", "find", "find-hard")
BOUNDED_CONFIG_PROFILES = {
    (1, 64, 32): "quick",
    (5, 4096, 4096): "matched-scaling-extended-5s",
    (15, 1024, 256): "find-valid",
    (5, 1_000_000, 1_000_000): "capacity-safe-extended-5s",
    (20, 1_000_000, 1_000_000): "capacity-safe-extended-20s",
    (300, 1_000_000, 1_000_000): "official-extended-300s",
}
REQUIRED_TRACE_EVENTS = (
    "reserve",
    "prepare",
    "grant_direct",
    "persist",
    "commit",
    "publish",
    "grant_direct_read",
    "release_direct_read",
)
LEGACY_COUNTERS = (
    "legacy_read_file_block_ops",
    "legacy_write_file_block_ops",
    "legacy_read_fabric_block_ops",
    "legacy_write_fabric_block_ops",
)
FATAL_SERVER_PATTERN = re.compile(
    r"cxl pool exhausted|\bnospace\b|no space left|panicked at|"
    r"lifecycle direct-final disabled|failed to recover lifecycle|poisonerror",
    re.IGNORECASE,
)
CLIENT_ERROR_PATTERN = re.compile(
    r"checksum.*(?:error|mismatch)|incorrect data|\benospc\b|no space left|"
    r"segmentation fault|assertion.*failed|\bpanic(?:ked)?\b|"
    r"intercept disabled|client init failed|forwarded to kernel|"
    r"LEGOFS_REMOVE_FAILURE|LEGOFS_REMOVE_METADATA_FAILED|"
    r"LEGOFS_DIRECT_MUTATION_HANDOFF_FAILED|"
    r"LEGOFS_DIRECT_MUTATION_RETRY(?:_COMPLETE)?|"
    r"LEGOFS_FIRST_LEGOFS_NON_NOT_FOUND_ERROR|FAILED in POSIX_",
    re.IGNORECASE,
)
RAS_PATTERN = re.compile(
    r"mce|machine check|edac|ecc (?:error|event)|poison|memory failure|"
    r"hardware error|aer:.*(?:error|fatal)|cxl.*(?:error|fail|poison)|"
    r"oom-kill|out of memory",
    re.IGNORECASE,
)
CXL_SERVER_LAYOUT_PATTERN = re.compile(
    r"LEGOFS_SERVER_INIT_STAGE=cxl_bootstrap_bound\s+"
    r"address=\S+\s+authority=(\d+)\s+region=\S+\s+layout_digest=\d+\s+"
    r"data_pool_offset=(\d+)\s+data_pool_length=(\d+)"
)
SYSTEM_SYNC_BRIDGED_TOKEN = "LEGOFS_SYSTEM_SYNC_BRIDGED"
INTERCEPT_EXECUTABLE_SKIPPED_TOKEN = "LEGOFS_INTERCEPT_EXECUTABLE_SKIPPED"
FORBIDDEN_CXL_COUNTERS = (
    "unsupported_serving_calls_after_cxl_ready",
    "filesystem_tcp_requests_after_cxl_ready",
    "legacy_tarpc_calls_after_cxl_ready",
    "blob_tcp_bytes_after_cxl_ready",
    "transport_fallbacks_after_cxl_ready",
)
EXPECTED_GIGA_LLC_IDS = {cpu: cpu // 6 for cpu in range(24)}
GIGA_CLIENT_CPUS = (1, 7, 13, 2, 8, 14, 3, 9, 15, 4)


class RunnerError(RuntimeError):
    pass


@dataclass(frozen=True)
class PoolGeometry:
    layout_version: int
    requested_data_bytes: int
    data_bytes: int
    max_extents: int
    descriptor_count: int
    publication_descriptor_offset: int
    publication_descriptor_count: int
    header_bytes: int
    file_bytes: int
    map_alignment: int
    small_segment_count: int
    small_segment_bytes: int
    small_cell_count: int
    small_area_offset: int
    small_area_bytes: int
    general_data_offset: int
    format_checksum: int


def align_up(value: int, alignment: int) -> int:
    if value < 0 or alignment <= 0 or alignment & (alignment - 1):
        raise RunnerError("invalid aligned pool geometry")
    return (value + alignment - 1) // alignment * alignment


def make_pool_geometry(data_bytes: int, max_extents: int) -> PoolGeometry:
    if data_bytes <= 0 or data_bytes % EXTENT_PAGE_BYTES:
        raise RunnerError("pool data capacity must be a positive 4 KiB multiple")
    if not 1 <= max_extents <= 0xFFFF_FFFF:
        raise RunnerError("pool max extents must be between 1 and 2^32-1")
    descriptor_count = max_extents
    publication_offset = (
        POOL_SUPERBLOCK_BYTES
        + descriptor_count * EXTENT_DESCRIPTOR_BYTES
        + PUBLICATION_DESCRIPTOR_BYTES
        - 1
    ) // PUBLICATION_DESCRIPTOR_BYTES * PUBLICATION_DESCRIPTOR_BYTES
    header_bytes = (
        (
            publication_offset
            + descriptor_count * PUBLICATION_DESCRIPTOR_BYTES
            + EXTENT_PAGE_BYTES
            - 1
        )
        // EXTENT_PAGE_BYTES
    ) * EXTENT_PAGE_BYTES
    return PoolGeometry(
        layout_version=POOL_LAYOUT_VERSION,
        requested_data_bytes=data_bytes,
        data_bytes=data_bytes,
        max_extents=max_extents,
        descriptor_count=descriptor_count,
        publication_descriptor_offset=publication_offset,
        publication_descriptor_count=descriptor_count,
        header_bytes=header_bytes,
        file_bytes=header_bytes + data_bytes,
        map_alignment=DEFAULT_CXL_MAP_ALIGNMENT,
        small_segment_count=0,
        small_segment_bytes=0,
        small_cell_count=0,
        small_area_offset=0,
        small_area_bytes=0,
        general_data_offset=header_bytes,
        format_checksum=0,
    )


def packed_format_checksum(geometry: PoolGeometry) -> int:
    fields = (
        geometry.layout_version,
        geometry.descriptor_count,
        geometry.header_bytes,
        geometry.data_bytes,
        geometry.data_bytes,
        geometry.file_bytes,
        geometry.map_alignment,
        MIB,
        0,
        geometry.publication_descriptor_offset,
        geometry.publication_descriptor_count,
        geometry.small_segment_count,
        geometry.small_segment_bytes,
        geometry.small_cell_count,
        geometry.small_area_offset,
        geometry.small_area_bytes,
        geometry.general_data_offset,
    )
    value = 0xCBF2_9CE4_8422_2325
    for field in fields:
        for byte in int(field).to_bytes(8, "little"):
            value = ((value ^ byte) * 0x0000_0100_0000_01B3) & 0xFFFF_FFFF_FFFF_FFFF
    return value


def make_packed_pool_geometry(
    data_bytes: int,
    max_extents: int,
    small_segment_count: int | None = None,
    map_alignment: int = DEFAULT_CXL_MAP_ALIGNMENT,
) -> PoolGeometry:
    if data_bytes <= 0 or data_bytes % SMALL_CELL_BYTES:
        raise RunnerError("pool data capacity must be a positive 4 KiB multiple")
    if not 1 <= max_extents <= 0xFFFF_FFFF:
        raise RunnerError("pool max extents must be between 1 and 2^32-1")
    if (
        map_alignment < SMALL_CELL_BYTES
        or map_alignment & (map_alignment - 1)
        or map_alignment % SMALL_CELL_BYTES
    ):
        raise RunnerError("CXL map alignment must be a power-of-two 4 KiB multiple")
    segment_bytes = max(MIN_SMALL_SEGMENT_BYTES, map_alignment)
    cells_per_segment = segment_bytes // SMALL_CELL_BYTES
    if small_segment_count is None:
        small_segment_count = data_bytes // (2 * segment_bytes)
    if not 1 <= small_segment_count <= 0xFFFF_FFFF:
        raise RunnerError("packed small-segment count must be between 1 and 2^32-1")
    small_area_bytes = small_segment_count * segment_bytes
    if small_area_bytes + map_alignment > data_bytes:
        raise RunnerError("packed small-segment area leaves no aligned general extent area")
    small_cell_count = small_segment_count * cells_per_segment
    publication_descriptor_count = small_cell_count + max_extents
    publication_offset = align_up(
        POOL_SUPERBLOCK_BYTES + max_extents * EXTENT_DESCRIPTOR_BYTES,
        PUBLICATION_DESCRIPTOR_BYTES,
    )
    header_bytes = align_up(
        publication_offset
        + publication_descriptor_count * PUBLICATION_DESCRIPTOR_BYTES,
        map_alignment,
    )
    general_data_offset = header_bytes + small_area_bytes
    geometry = PoolGeometry(
        layout_version=PACKED_POOL_LAYOUT_VERSION,
        requested_data_bytes=data_bytes,
        data_bytes=data_bytes - small_area_bytes,
        max_extents=max_extents,
        descriptor_count=max_extents,
        publication_descriptor_offset=publication_offset,
        publication_descriptor_count=publication_descriptor_count,
        header_bytes=header_bytes,
        file_bytes=header_bytes + data_bytes,
        map_alignment=map_alignment,
        small_segment_count=small_segment_count,
        small_segment_bytes=segment_bytes,
        small_cell_count=small_cell_count,
        small_area_offset=header_bytes,
        small_area_bytes=small_area_bytes,
        general_data_offset=general_data_offset,
        format_checksum=0,
    )
    return PoolGeometry(
        **{
            **geometry.__dict__,
            "format_checksum": packed_format_checksum(geometry),
        }
    )


DEFAULT_POOL_GEOMETRY = make_pool_geometry(
    DEFAULT_POOL_DATA_GIB * GIB, DEFAULT_LIFECYCLE_MAX_EXTENTS
)
# Compatibility aliases used by focused tests and downstream analysis.
POOL_DATA_BYTES = DEFAULT_POOL_GEOMETRY.data_bytes
LIFECYCLE_MAX_EXTENTS = DEFAULT_POOL_GEOMETRY.max_extents
POOL_DESCRIPTOR_COUNT = DEFAULT_POOL_GEOMETRY.descriptor_count
POOL_PUBLICATION_DESCRIPTOR_OFFSET = (
    DEFAULT_POOL_GEOMETRY.publication_descriptor_offset
)
POOL_HEADER_BYTES = DEFAULT_POOL_GEOMETRY.header_bytes
POOL_BYTES = DEFAULT_POOL_GEOMETRY.file_bytes


def configured_pool_geometry(args: argparse.Namespace) -> PoolGeometry:
    data_bytes = getattr(args, "pool_data_gib", DEFAULT_POOL_DATA_GIB) * GIB
    if getattr(args, "serving_transport", "legacy") == "cxl":
        data_bytes = args.region_size_gib * GIB
    max_extents = getattr(args, "pool_max_extents", DEFAULT_LIFECYCLE_MAX_EXTENTS)
    if getattr(args, "packed_small_segments", "off") == "on":
        requested = getattr(args, "small_segment_count", 0)
        return make_packed_pool_geometry(
            data_bytes,
            max_extents,
            None if requested == 0 else requested,
        )
    return make_pool_geometry(data_bytes, max_extents)


def partition_pool_geometry(
    pool_length: int, max_extents: int, *, small_segment_count: int = 0,
) -> PoolGeometry:
    if small_segment_count:
        # Header capacity depends on descriptor and small-cell counts, not
        # the region's general data capacity. Use the server's actual partition.
        probe = make_packed_pool_geometry(
            (small_segment_count + 1) * MIN_SMALL_SEGMENT_BYTES,
            max_extents, small_segment_count,
        )
        geometry = make_packed_pool_geometry(
            pool_length - probe.header_bytes, max_extents, small_segment_count,
        )
    else:
        probe = make_pool_geometry(EXTENT_PAGE_BYTES, max_extents)
        geometry = make_pool_geometry(pool_length - probe.header_bytes, max_extents)
    if geometry.file_bytes != pool_length:
        raise RunnerError("CXL data-pool length does not exactly fit lifecycle geometry")
    return geometry


@dataclass(frozen=True)
class RuntimePaths:
    allowed_root: Path
    run_root: Path
    bundle: Path
    server: Path
    intercept: Path
    inspector: Path
    io500: Path
    verifier: Path
    mpirun: Path
    env: Path
    strings: Path
    config_source: Path
    directory_smoke: Path
    placement_verifier: Path | None
    numactl: Path | None
    rank_launcher: Path | None


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def write_json(path: Path, value: Any) -> None:
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise RunnerError(f"cannot read JSON {path}: {error}") from error


def command_result(
    command: list[str],
    *,
    env: dict[str, str] | None = None,
    cwd: Path | None = None,
    timeout: int = 60,
) -> dict[str, Any]:
    try:
        completed = subprocess.run(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
            cwd=cwd,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired as error:
        raise RunnerError(f"command timed out after {timeout}s: {command}") from error
    return {
        "command": command,
        "rc": completed.returncode,
        "stdout": completed.stdout,
        "stderr": completed.stderr,
    }


def required_command(
    command: list[str],
    *,
    env: dict[str, str] | None = None,
    cwd: Path | None = None,
    timeout: int = 60,
) -> dict[str, Any]:
    result = command_result(command, env=env, cwd=cwd, timeout=timeout)
    if result["rc"] != 0:
        raise RunnerError(
            f"command failed rc={result['rc']}: {command}: {result['stderr'][-2000:]}"
        )
    return result


def strict_descendant(path: Path, root: Path, label: str) -> Path:
    resolved = path.resolve(strict=False)
    resolved_root = root.resolve(strict=True)
    if resolved == resolved_root or resolved_root not in resolved.parents:
        raise RunnerError(f"{label} must be a strict child of {resolved_root}: {resolved}")
    return resolved


def resolve_file(path: str, label: str, *, executable: bool) -> Path:
    resolved = Path(path).resolve(strict=True)
    if not resolved.is_file():
        raise RunnerError(f"{label} is not a regular file: {resolved}")
    if executable and not os.access(resolved, os.X_OK):
        raise RunnerError(f"{label} is not executable: {resolved}")
    return resolved


def require_embedded_version(strings: Path, binary: Path) -> dict[str, Any]:
    output = required_command([str(strings), str(binary)], timeout=120)["stdout"]
    versions = sorted(set(re.findall(r"io500-[A-Za-z0-9_.-]+", output)))
    accepted = [
        version
        for version in versions
        if version == IO500_VERSION
        or re.fullmatch(re.escape(IO500_VERSION) + r"-[1-9][0-9]*", version)
        or re.fullmatch(
            re.escape(IO500_VERSION) + r"-[1-9][0-9]*-g[0-9a-f]{7,40}",
            version,
        )
    ]
    if not accepted:
        raise RunnerError(f"{binary} does not embed required version {IO500_VERSION}")
    return {"required": IO500_VERSION, "accepted": accepted, "observed": versions}


def require_matching_io500_identities(
    program: dict[str, Any], verifier: dict[str, Any]
) -> None:
    if program["accepted"] != verifier["accepted"]:
        raise RunnerError(
            "IO500 program and verifier embed different accepted identities: "
            f"{program['accepted']} != {verifier['accepted']}"
        )


def parse_linux_list(value: str) -> set[int]:
    nodes: set[int] = set()
    for field in value.strip().split(","):
        if not field:
            continue
        parts = field.split("-", 1)
        try:
            start = int(parts[0], 10)
            end = int(parts[1], 10) if len(parts) == 2 else start
        except ValueError as error:
            raise RunnerError(f"invalid Linux list: {value!r}") from error
        if start < 0 or end < start:
            raise RunnerError(f"invalid Linux list: {value!r}")
        nodes.update(range(start, end + 1))
    return nodes


def parse_physical_cpu_map(value: str | None) -> tuple[int, ...]:
    if value is None:
        raise RunnerError("CXL serving requires --client-cpus")
    fields = value.split(",")
    if not fields or any(re.fullmatch(r"[0-9]+", field) is None for field in fields):
        raise RunnerError("--client-cpus must contain comma-separated physical CPU IDs")
    cpus = tuple(int(field, 10) for field in fields)
    if len(set(cpus)) != len(cpus):
        raise RunnerError("--client-cpus contains duplicate physical CPU IDs")
    return cpus


def requested_server_cpus(args: argparse.Namespace) -> tuple[int, ...]:
    representative = getattr(args, "server_cpu", None)
    if representative is None or representative < 0:
        raise RunnerError("native CXL serving requires a nonnegative --server-cpu")
    value = getattr(args, "server_cpus", None)
    cpus = parse_physical_cpu_map(value) if value else (representative,)
    if representative not in cpus:
        raise RunnerError("--server-cpus must include --server-cpu")
    return cpus


def serving_client_lane_count(max_clients: int) -> int:
    if max_clients > CXL_ROLE_SEPARATED_CONTROL_LANES:
        return max_clients - CXL_ROLE_SEPARATED_CONTROL_LANES
    return max_clients


def validate_native_cxl_topology(args: argparse.Namespace) -> tuple[int, ...]:
    if getattr(args, "serving_transport", "legacy") != "cxl":
        return ()
    if args.claim != "cxl-numa-samehost":
        raise RunnerError("native CXL serving requires --claim cxl-numa-samehost")
    if args.server_count != 1:
        raise RunnerError("native CXL serving currently requires exactly one server")
    cpus = parse_physical_cpu_map(getattr(args, "client_cpus", None))
    if len(cpus) != args.mpi_ranks:
        raise RunnerError("--client-cpus count must equal --mpi-ranks")
    server_cpus = requested_server_cpus(args)
    if set(server_cpus).intersection(cpus):
        raise RunnerError("server and client physical CPUs must not overlap")
    region_size_gib = getattr(args, "region_size_gib", 0)
    if not 1 <= region_size_gib <= 1024:
        raise RunnerError("--region-size-gib must be between 1 and 1024")
    max_clients = getattr(args, "serving_max_clients", 0)
    if not 1 <= max_clients <= 4096:
        raise RunnerError("--serving-max-clients must be between 1 and 4096")
    required_lanes = args.mpi_ranks + CXL_DIAGNOSTIC_LANES
    if required_lanes > serving_client_lane_count(max_clients):
        raise RunnerError(
            "CXL serving layout lacks distinct rank and diagnostic CLIENT_FS lanes"
        )
    return cpus


def read_optional(path: Path) -> str | None:
    try:
        return path.read_text(encoding="ascii", errors="replace").strip()
    except FileNotFoundError:
        return None


def status_list(status: str, key: str) -> set[int] | None:
    prefix = key + ":"
    values = [line.split(":", 1)[1].strip() for line in status.splitlines() if line.startswith(prefix)]
    if not values:
        return None
    if len(values) != 1:
        raise RunnerError(f"duplicate {key} in process status")
    return parse_linux_list(values[0])


def cpu_llc_id(cpu: int) -> int:
    value = read_optional(Path(f"/sys/devices/system/cpu/cpu{cpu}/cache/index3/id"))
    try:
        llc_id = int(value, 10) if value is not None else -1
    except ValueError as error:
        raise RunnerError(f"CPU {cpu} LLC ID is malformed: {value!r}") from error
    if llc_id < 0:
        raise RunnerError(f"CPU {cpu} has no readable index3 LLC ID")
    return llc_id


def requested_giga_cpu_llcs(args: argparse.Namespace) -> dict[str, Any]:
    clients = validate_native_cxl_topology(args)
    server_cpus = requested_server_cpus(args)
    if args.mpi_ranks not in (1, 2, 3, 6, 10):
        raise RunnerError("giga native topology supports only 1/2/3/6/10C1S")
    if clients != GIGA_CLIENT_CPUS[:args.mpi_ranks] or args.server_cpu != 19:
        raise RunnerError("requested CPUs do not match the reviewed giga topology")
    if any(cpu not in range(18, 24) for cpu in server_cpus):
        raise RunnerError("server CPUs must stay in the reviewed physical-core set")
    physical_cores = set()
    for cpu in (*clients, *server_cpus):
        topology = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        package = read_optional(topology / "physical_package_id")
        core = read_optional(topology / "core_id")
        if package is None or core is None:
            raise RunnerError(f"CPU {cpu} lacks physical core topology")
        identity = (int(package), int(core))
        if identity in physical_cores:
            raise RunnerError("requested CPUs share a physical core (SMT siblings)")
        physical_cores.add(identity)
    records = [
        {
            "role": f"client{rank}",
            "requested_cpu": cpu,
            "llc_id": cpu_llc_id(cpu),
        }
        for rank, cpu in enumerate(clients)
    ]
    records.append(
        {
            "role": "server0",
            "requested_cpu": args.server_cpu,
            "requested_cpus": list(server_cpus),
            "llc_id": cpu_llc_id(args.server_cpu),
        }
    )
    for record in records:
        expected = EXPECTED_GIGA_LLC_IDS[record["requested_cpu"]]
        if record["llc_id"] != expected:
            raise RunnerError(
                f"giga {record['role']} LLC changed: {record['llc_id']} != {expected}"
            )
    if any(record["llc_id"] == records[-1]["llc_id"] for record in records[:-1]):
        raise RunnerError("server and clients must occupy distinct LLC IDs")
    server_llc = records[-1]["llc_id"]
    if any(cpu_llc_id(cpu) != server_llc for cpu in server_cpus):
        raise RunnerError("all requested server CPUs must share the reviewed server LLC")
    return {"accepted": True, "roles": records}


def process_cpu_placement(
    pid: int,
    role: str,
    requested_cpu: int,
    requested_cpus: tuple[int, ...] | None = None,
) -> dict[str, Any]:
    process_root = Path(f"/proc/{pid}")
    try:
        status = (process_root / "status").read_text(
            encoding="ascii", errors="replace"
        )
        task_statuses = [
            task.read_text(encoding="ascii", errors="replace")
            for task in sorted((process_root / "task").glob("*/status"))
        ]
    except (FileNotFoundError, PermissionError) as error:
        raise RunnerError(f"cannot inspect {role} process affinity: {error}") from error
    allowed = status_list(status, "Cpus_allowed_list")
    task_allowed = [status_list(task, "Cpus_allowed_list") for task in task_statuses]
    expected = set(requested_cpus or (requested_cpu,))
    if requested_cpu not in expected:
        raise RunnerError(f"{role} representative CPU is absent from its CPU set")
    if allowed != expected or not task_allowed or any(
        item != expected for item in task_allowed
    ):
        raise RunnerError(f"{role} process or task affinity escaped CPUs {sorted(expected)}")
    return {
        "role": role,
        "pid": pid,
        "requested_cpu": requested_cpu,
        "requested_cpus": sorted(expected),
        "allowed_cpus": sorted(allowed),
        "task_count": len(task_allowed),
        "task_allowed_cpus": [sorted(item or set()) for item in task_allowed],
        "llc_id": cpu_llc_id(requested_cpu),
    }


def validate_cpu_llc_placement(
    args: argparse.Namespace,
    server: dict[str, Any],
    clients: list[dict[str, Any]],
) -> dict[str, Any]:
    expected_client_cpus = parse_physical_cpu_map(args.client_cpus)
    if len(clients) != args.mpi_ranks:
        raise RunnerError("client placement records do not cover every MPI rank")
    by_rank = {record.get("rank"): record for record in clients}
    if set(by_rank) != set(range(args.mpi_ranks)):
        raise RunnerError("client placement rank identities are missing or duplicated")
    ordered = [by_rank[rank] for rank in range(args.mpi_ranks)]
    roles = [server, *ordered]
    server_cpus = requested_server_cpus(args)
    expected_cpus = [args.server_cpu, *expected_client_cpus]
    expected_cpu_sets = [sorted(server_cpus), *([cpu] for cpu in expected_client_cpus)]
    expected_roles = ["server0", *(f"client{rank}" for rank in range(args.mpi_ranks))]
    for record, role, cpu, cpu_set in zip(
        roles, expected_roles, expected_cpus, expected_cpu_sets
    ):
        if (
            record.get("role") != role
            or record.get("requested_cpu") != cpu
            or record.get("allowed_cpus") != cpu_set
            or record.get("llc_id") != EXPECTED_GIGA_LLC_IDS.get(cpu)
        ):
            raise RunnerError(f"{role} CPU/LLC placement evidence is inconsistent")
    if any(record["llc_id"] == server["llc_id"] for record in ordered):
        raise RunnerError("server/client roles share an LLC ID")
    for record in ordered:
        begin = record.get("begin_ns")
        end = record.get("end_ns")
        if (
            not isinstance(begin, int)
            or not isinstance(end, int)
            or begin < 0
            or end <= begin
            or record.get("rc") != 0
        ):
            raise RunnerError("client placement record lacks a successful execution interval")
    overlap = min(record["end_ns"] for record in ordered) - max(
        record["begin_ns"] for record in ordered
    )
    if overlap <= 0:
        raise RunnerError("MPI client execution intervals did not overlap")
    return {
        "accepted": True,
        "server": server,
        "clients": ordered,
        "client_overlap_ns": overlap,
    }


def mount_record(path: Path) -> dict[str, str]:
    output = required_command(
        ["findmnt", "-T", str(path), "-n", "-o", "FSTYPE,TARGET,SOURCE,OPTIONS"]
    )["stdout"].strip()
    fields = output.split(maxsplit=3)
    if len(fields) < 3:
        raise RunnerError(f"cannot parse findmnt output for {path}: {output!r}")
    return {
        "filesystem": fields[0],
        "target": fields[1],
        "source": fields[2],
        "options": fields[3] if len(fields) == 4 else "",
    }


def disk_record(path: Path) -> dict[str, int | str]:
    usage = shutil.disk_usage(path)
    return {
        "path": str(path),
        "total": usage.total,
        "used": usage.used,
        "free": usage.free,
    }


def edac_counters() -> dict[str, int]:
    counters: dict[str, int] = {}
    for pattern in (
        "/sys/devices/system/edac/mc/mc*/ce_count",
        "/sys/devices/system/edac/mc/mc*/ue_count",
    ):
        for path in sorted(Path("/").glob(pattern.lstrip("/"))):
            value = read_optional(path)
            if value is None:
                continue
            try:
                counters[str(path)] = int(value, 10)
            except ValueError as error:
                raise RunnerError(f"invalid EDAC counter {path}: {value!r}") from error
    return counters


def ras_snapshot() -> dict[str, Any]:
    journal = required_command(["journalctl", "-k", "-b", "--no-pager"], timeout=120)
    return {
        "captured_at": utc_now(),
        "kernel_lines": [
            line for line in journal["stdout"].splitlines() if RAS_PATTERN.search(line)
        ],
        "edac": edac_counters(),
    }


def ras_delta(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    before_lines = Counter(before.get("kernel_lines", []))
    after_lines = Counter(after.get("kernel_lines", []))
    new_lines = list((after_lines - before_lines).elements())
    keys = sorted(set(before.get("edac", {})) | set(after.get("edac", {})))
    counters = {
        key: int(after.get("edac", {}).get(key, 0))
        - int(before.get("edac", {}).get(key, 0))
        for key in keys
    }
    return {
        "accepted": not new_lines and all(value == 0 for value in counters.values()),
        "new_kernel_lines": new_lines,
        "edac_delta": counters,
    }


def host_snapshot(run_parent: Path, allowed_root: Path) -> dict[str, Any]:
    status = Path("/proc/self/status").read_text(encoding="ascii", errors="replace")
    online = read_optional(Path("/sys/devices/system/node/online"))
    return {
        "captured_at": utc_now(),
        "hostname": platform.node(),
        "architecture": platform.machine(),
        "uname": " ".join(platform.uname()),
        "online_nodes": online,
        "allowed_cpus": sorted(status_list(status, "Cpus_allowed_list") or set()),
        "allowed_memories": sorted(status_list(status, "Mems_allowed_list") or set()),
        "run_filesystem": mount_record(run_parent),
        "allowed_root_filesystem": mount_record(allowed_root),
        "root_disk": disk_record(Path("/")),
        "run_disk": disk_record(run_parent),
        "allowed_root_disk": disk_record(allowed_root),
        "cxl_mem0_ram_size": read_optional(Path("/sys/bus/cxl/devices/mem0/ram/size")),
        "cxl_mem0_pmem_size": read_optional(Path("/sys/bus/cxl/devices/mem0/pmem/size")),
    }


def validate_host(args: argparse.Namespace, snapshot: dict[str, Any]) -> None:
    pool = configured_pool_geometry(args)
    expected_arch = "riscv64" if args.claim == "native-riscv64-file-backed" else "x86_64"
    if snapshot["architecture"] != expected_arch:
        raise RunnerError(
            f"host architecture {snapshot['architecture']} does not match {expected_arch}"
        )
    required_run_bytes = (
        getattr(args, "region_size_gib", DEFAULT_REGION_SIZE_GIB) * GIB
        if getattr(args, "serving_transport", "legacy") == "cxl"
        else pool.file_bytes
    )
    if int(snapshot["run_disk"]["free"]) < required_run_bytes + 512 * MIB:
        raise RunnerError("run filesystem lacks the bounded pool safety margin")
    if int(snapshot["allowed_root_disk"]["free"]) < 512 * MIB:
        raise RunnerError("bundle filesystem lacks the result safety margin")
    if args.claim != "cxl-numa-samehost":
        return
    if snapshot["run_filesystem"]["filesystem"] != "tmpfs":
        raise RunnerError("CXL-NUMA run root must be on tmpfs")
    try:
        cxl_ram_bytes = int(str(snapshot["cxl_mem0_ram_size"]), 0)
        cxl_pmem_bytes = int(str(snapshot["cxl_mem0_pmem_size"]), 0)
    except (TypeError, ValueError) as error:
        raise RunnerError("mem0 CXL capacity is unavailable or malformed") from error
    if cxl_ram_bytes <= 0:
        raise RunnerError("mem0 exposes no volatile CXL RAM")
    if cxl_pmem_bytes != 0:
        raise RunnerError("mem0 unexpectedly exposes persistent capacity")
    if args.memory_node == args.wrong_node:
        raise RunnerError("CXL memory and control nodes must differ")
    online_text = snapshot.get("online_nodes")
    if online_text is None:
        raise RunnerError("NUMA node inventory is unavailable")
    online = parse_linux_list(online_text)
    allowed_memory = set(snapshot["allowed_memories"])
    if args.cpu_node not in online or args.memory_node not in online or args.wrong_node not in online:
        raise RunnerError("requested CPU, memory, or control node is offline")
    if args.memory_node not in allowed_memory:
        raise RunnerError("requested CXL memory node is outside the allowed memory set")
    node_cpus = read_optional(Path(f"/sys/devices/system/node/node{args.cpu_node}/cpulist"))
    if not node_cpus:
        raise RunnerError("requested CPU node has no CPUs")
    if not parse_linux_list(node_cpus) & set(snapshot["allowed_cpus"]):
        raise RunnerError("requested CPU node has no CPU in the allowed set")
    if getattr(args, "serving_transport", "legacy") == "cxl":
        role_cpus = {*validate_native_cxl_topology(args), args.server_cpu}
        allowed_cpus = set(snapshot["allowed_cpus"])
        node_cpu_set = parse_linux_list(node_cpus)
        if not role_cpus <= allowed_cpus:
            raise RunnerError("requested role CPU is outside the process allowed CPU set")
        if not role_cpus <= node_cpu_set:
            raise RunnerError("requested role CPU is outside --cpu-node")
    cxl_cpus = read_optional(Path(f"/sys/devices/system/node/node{args.memory_node}/cpulist"))
    if cxl_cpus not in (None, ""):
        raise RunnerError(
            f"CXL memory node {args.memory_node} unexpectedly contains CPUs"
        )


def config_parser(path: Path) -> configparser.ConfigParser:
    parser = configparser.ConfigParser(interpolation=None, strict=True)
    parser.optionxform = str
    try:
        with path.open("r", encoding="utf-8") as source:
            parser.read_file(source)
    except (OSError, configparser.Error) as error:
        raise RunnerError(f"cannot parse IO500 config {path}: {error}") from error
    return parser


def validate_config_source(path: Path) -> dict[str, Any]:
    config = config_parser(path)
    try:
        geometry = (
            config.getint("debug", "stonewall-time"),
            config.getint("mdtest-easy", "n"),
            config.getint("mdtest-hard", "n"),
        )
    except (configparser.Error, ValueError) as error:
        raise RunnerError("bounded IO500 profile geometry is malformed") from error
    profile = BOUNDED_CONFIG_PROFILES.get(geometry)
    if profile is None:
        raise RunnerError(
            "IO500 config must match a reviewed stonewall/metadata profile"
        )
    official_geometry = profile in (
        "capacity-safe-extended-5s",
        "capacity-safe-extended-20s",
        "official-extended-300s",
    )
    if profile == "matched-scaling-extended-5s":
        # Shared with the namespace matrix: finite live data and all22 phases.
        # Keep this an explicit diagnostic profile, never official geometry.
        expected = {
            "global": {"scc": "FALSE", "drop-caches": "FALSE"},
            "ior-easy": {"transferSize": "2m", "blockSize": "512m",
                         "filePerProc": "TRUE", "uniqueDir": "FALSE"},
            "ior-easy-write": {"legofs-fixed-work": "TRUE"},
            "mdtest-easy-write": {"legofs-fixed-work": "TRUE"},
            "ior-hard": {"segmentCount": "4096"},
            "mdtest-hard": {"files-per-dir": "4096"},
            "mdworkbench": {"precreatePerSet": "64", "filesPerProc": "64",
                            "waitingTime": "0.0"},
        }
        for section in ("ior-rnd4K", "ior-rnd1MB"):
            expected[section] = {"blockSize": "536870912",
                                 "legofs-segment-count": "1", "randomPrefill": "0"}
        for section, options in expected.items():
            for option, value in options.items():
                if config.get(section, option, fallback=None) != value:
                    raise RunnerError(f"matched scaling geometry changed: {section}.{option}")
    elif official_geometry:
        if config.getboolean("global", "scc", fallback=True):
            raise RunnerError("official-geometry profile must not use SCC rules")
        if config.get("ior-easy", "transferSize", fallback=None) != "2m":
            raise RunnerError("official-geometry IO500 easy transfer size changed")
        if config.get("ior-easy", "blockSize", fallback=None) != "9920000m":
            raise RunnerError("official-geometry IO500 easy block size changed")
        if config.get("ior-hard", "segmentCount", fallback=None) != "10000000":
            raise RunnerError("official-geometry IO500 hard segment count changed")
        for section in ("ior-rnd4K", "ior-rnd1MB"):
            if config.get(section, "blockSize", fallback=None) != "1073741824":
                raise RunnerError(
                    f"official-geometry IO500 {section} block size changed"
                )
        for option in ("precreatePerSet", "filesPerProc"):
            if config.get("mdworkbench", option, fallback=None) != "":
                raise RunnerError(
                    f"official-geometry IO500 mdworkbench {option} must remain adaptive"
                )
    else:
        if config.get("ior-easy", "blockSize", fallback=None) != "64m":
            raise RunnerError("bounded IO500 easy block size changed")
        if config.get("ior-hard", "segmentCount", fallback=None) != "256":
            raise RunnerError("bounded IO500 hard segment count changed")
        for section in ("ior-rnd4K", "ior-rnd1MB"):
            if config.get(section, "blockSize", fallback=None) != "67108864":
                raise RunnerError(f"bounded IO500 {section} block size changed")
        if config.get("mdworkbench", "precreatePerSet", fallback=None) != "2":
            raise RunnerError("bounded IO500 mdworkbench precreate count changed")
        if config.get("mdworkbench", "filesPerProc", fallback=None) != "2":
            raise RunnerError("bounded IO500 mdworkbench operation count changed")
    for task in EXPECTED_TASKS:
        if not config.has_section(task) or not config.has_option(task, "run"):
            raise RunnerError(f"required IO500 task lacks an explicit run setting: {task}")
        if not config.getboolean(task, "run"):
            raise RunnerError(f"required IO500 task is disabled: {task}")
    return {
        "path": str(path),
        "profile": profile,
        "stonewall_seconds": geometry[0],
        "mdtest_easy_files_per_rank": geometry[1],
        "mdtest_hard_files_per_rank": geometry[2],
        "tasks": list(EXPECTED_TASKS),
    }


def render_effective_config(
    source: Path,
    output: Path,
    datadir: Path,
    resultdir: Path,
    mpi_ranks: int,
) -> None:
    config = config_parser(source)
    config["global"]["datadir"] = str(datadir)
    config["global"]["resultdir"] = str(resultdir)
    for section in FIND_TASKS:
        config[section]["nproc"] = str(mpi_ranks)
    with output.open("w", encoding="utf-8") as target:
        config.write(target, space_around_delimiters=True)


def executable_users(paths: Iterable[Path]) -> list[dict[str, Any]]:
    wanted = {str(path.resolve()) for path in paths}
    users: list[dict[str, Any]] = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit() or int(entry.name) == os.getpid():
            continue
        try:
            executable = str((entry / "exe").resolve(strict=True))
            if executable not in wanted:
                continue
            command = (entry / "cmdline").read_bytes().replace(b"\0", b" ").decode(
                "utf-8", errors="replace"
            )
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            continue
        users.append({"pid": int(entry.name), "executable": executable, "command": command})
    return users


def port_is_free(port: int) -> bool:
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        probe.bind(("127.0.0.1", port))
    except OSError:
        return False
    finally:
        probe.close()
    return True


def resolve_paths(args: argparse.Namespace) -> RuntimePaths:
    allowed = Path(args.allowed_root).resolve(strict=True)
    if not allowed.is_dir():
        raise RunnerError(f"allowed root is not a directory: {allowed}")
    bundle = strict_descendant(Path(args.bundle_dir), allowed, "bundle directory")
    if args.claim == "cxl-numa-samehost":
        run = Path(args.run_root).resolve(strict=False)
        if run.parent != Path("/dev/shm"):
            raise RunnerError("CXL-NUMA run root must be a direct child of /dev/shm")
    else:
        run = strict_descendant(Path(args.run_root), allowed, "run root")
    if run == bundle or run in bundle.parents or bundle in run.parents:
        raise RunnerError("run root and bundle directory must not contain one another")
    if run.exists() or bundle.exists():
        raise RunnerError("run root and bundle directory must both be fresh")

    config_source = resolve_file(args.config_source, "IO500 config", executable=False)
    validate_config_source(config_source)
    strings_command = shutil.which("strings")
    if strings_command is None:
        raise RunnerError("strings is required to validate IO500 binaries")
    placement: Path | None = None
    numactl: Path | None = None
    rank_launcher: Path | None = None
    if args.claim == "cxl-numa-samehost":
        if args.placement_verifier is None:
            raise RunnerError("CXL-NUMA run requires --placement-verifier")
        placement = resolve_file(
            args.placement_verifier, "lifecycle placement verifier", executable=False
        )
        numactl = resolve_file(args.numactl, "numactl", executable=True)
        if getattr(args, "serving_transport", "legacy") == "cxl":
            rank_launcher = resolve_file(
                args.rank_launcher, "native MPI rank launcher", executable=True
            )
    elif any(value is not None for value in (args.cpu_node, args.memory_node, args.wrong_node)):
        raise RunnerError("file-backed runs must not set NUMA node options")

    return RuntimePaths(
        allowed_root=allowed,
        run_root=run,
        bundle=bundle,
        server=resolve_file(args.server_bin, "LegoFS server", executable=True),
        intercept=resolve_file(args.intercept_so, "LegoFS intercept", executable=False),
        inspector=resolve_file(args.inspector_bin, "lifecycle inspector", executable=True),
        io500=resolve_file(args.io500_bin, "IO500", executable=True),
        verifier=resolve_file(args.io500_verify, "IO500 verifier", executable=True),
        mpirun=resolve_file(args.mpirun, "mpirun", executable=True),
        env=resolve_file("/usr/bin/env", "environment launcher", executable=True),
        strings=resolve_file(strings_command, "binary string reader", executable=True),
        config_source=config_source,
        directory_smoke=resolve_file(
            str(DIRECTORY_SMOKE_SOURCE), "POSIX directory smoke", executable=False
        ),
        placement_verifier=placement,
        numactl=numactl,
        rank_launcher=rank_launcher,
    )


def validate_build_manifest(path: Path, artifacts: dict[str, Path]) -> dict[str, Any]:
    record = read_json(path)
    if record.get("schema_version") != "giga.native-build.v1":
        raise RunnerError("native build manifest schema mismatch")
    for name, artifact in artifacts.items():
        expected = record.get("artifacts", {}).get(name, {})
        if expected.get("path") != str(artifact) or hashlib.sha256(artifact.read_bytes()).hexdigest() != expected.get("sha256"):
            raise RunnerError(f"native build artifact identity mismatch: {name}")
    source_manifest = path.with_name("source-files.sha256").read_bytes()
    if hashlib.sha256(source_manifest).hexdigest() != record.get("source_manifest_sha256"):
        raise RunnerError("native source manifest identity mismatch")
    source_root = Path(record["source_root"])
    for line in source_manifest.decode().splitlines():
        digest, relative = line.split(maxsplit=1)
        if hashlib.sha256((source_root / relative).read_bytes()).hexdigest() != digest:
            raise RunnerError(f"native source changed since build: {relative}")
    return record


def preflight(args: argparse.Namespace, paths: RuntimePaths) -> dict[str, Any]:
    pool = configured_pool_geometry(args)
    build_manifest = None
    if getattr(args, "build_manifest", None):
        build_manifest = validate_build_manifest(Path(args.build_manifest), {
            "legofs_server": paths.server, "legofs_bench": paths.inspector,
            "legofs_intercept": paths.intercept, "io500": paths.io500,
            "io500_verify": paths.verifier,
        })
    validate_native_cxl_topology(args)
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", args.run_id):
        raise RunnerError("--run-id contains unsupported characters")
    ports = [args.server_port + server for server in range(args.server_count)]
    if not ports or ports[0] < 1024 or ports[-1] > 65535:
        raise RunnerError("server port range must remain between 1024 and 65535")
    occupied = [port for port in ports if not port_is_free(port)]
    if occupied:
        raise RunnerError(f"server ports are already in use: {occupied}")
    users = executable_users((paths.server, paths.io500))
    if users:
        raise RunnerError(f"matching workload executable is already running: {users}")
    snapshot = host_snapshot(paths.run_root.parent, paths.allowed_root)
    validate_host(args, snapshot)
    artifacts = {}
    for name, path in (
        ("server", paths.server),
        ("intercept", paths.intercept),
        ("inspector", paths.inspector),
        ("io500", paths.io500),
        ("verifier", paths.verifier),
        ("mpirun", paths.mpirun),
        ("environment_launcher", paths.env),
        ("binary_string_reader", paths.strings),
        ("posix_directory_smoke", paths.directory_smoke),
    ):
        artifacts[name] = {
            "path": str(path),
            "file": required_command(["file", str(path)])["stdout"].strip(),
        }
    if paths.rank_launcher is not None:
        artifacts["rank_launcher"] = {
            "path": str(paths.rank_launcher),
            "file": required_command(["file", str(paths.rank_launcher)])["stdout"].strip(),
        }
    mpi_version = required_command([str(paths.mpirun), "--version"], timeout=60)
    io500_version = require_embedded_version(paths.strings, paths.io500)
    verifier_version = require_embedded_version(paths.strings, paths.verifier)
    require_matching_io500_identities(io500_version, verifier_version)
    cpu_llc = (
        requested_giga_cpu_llcs(args)
        if getattr(args, "serving_transport", "legacy") == "cxl"
        else None
    )
    return {
        "schema_version": RUN_SCHEMA,
        "build_manifest": build_manifest,
        "verdict": "accepted",
        "claim": args.claim,
        "run_id": args.run_id,
        "rank_scope": {
            "mpi_ranks": args.mpi_ranks,
            "physical_hosts": 1,
            "storage_servers": args.server_count,
        },
        "write_arena_slots": getattr(
            args, "write_arena_slots", DEFAULT_WRITE_ARENA_SLOTS
        ),
        "read_cache_entries": getattr(
            args, "read_cache_entries", DEFAULT_READ_CACHE_ENTRIES
        ),
        "pool": {
            "layout_version": pool.layout_version,
            "requested_data_bytes": pool.requested_data_bytes,
            "max_extents": pool.max_extents,
            "data_bytes": pool.data_bytes,
            "header_bytes": pool.header_bytes,
            "publication_descriptor_offset": pool.publication_descriptor_offset,
            "publication_descriptor_count": pool.publication_descriptor_count,
            "file_bytes": pool.file_bytes,
            "packed_small_segments": pool.layout_version == PACKED_POOL_LAYOUT_VERSION,
            "small_segment_count": pool.small_segment_count,
            "small_segment_bytes": pool.small_segment_bytes,
            "small_cell_count": pool.small_cell_count,
            "small_area_offset": pool.small_area_offset,
            "small_area_bytes": pool.small_area_bytes,
            "general_data_offset": pool.general_data_offset,
            "shared_region_bytes": (
                args.region_size_gib * GIB
                if getattr(args, "serving_transport", "legacy") == "cxl"
                else None
            ),
        },
        "host": snapshot,
        "cpu_llc": cpu_llc,
        "artifacts": artifacts,
        "versions": {
            "io500": io500_version,
            "verifier": verifier_version,
            "mpi": mpi_version["stdout"].splitlines()[:20],
        },
        "config": validate_config_source(paths.config_source),
    }


LEGACY_ENV_PREFIX = "BADFS_"


def clean_subprocess_env() -> dict[str, str]:
    blocked = {"LD_PRELOAD", "RUST_LOG"}
    # LegoFS binaries still honour pre-rename BADFS_* aliases, so drop both.
    return {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("LEGOFS_", LEGACY_ENV_PREFIX)) and key not in blocked
    }


def numa_prefix(args: argparse.Namespace, paths: RuntimePaths) -> list[str]:
    if args.claim != "cxl-numa-samehost":
        return []
    assert paths.numactl is not None
    return [
        str(paths.numactl),
        f"--cpunodebind={args.cpu_node}",
        f"--membind={args.memory_node}",
        "--",
    ]


def physical_cpu_prefix(
    args: argparse.Namespace, paths: RuntimePaths, physical_cpu: int
) -> list[str]:
    if getattr(args, "serving_transport", "legacy") != "cxl":
        return numa_prefix(args, paths)
    if physical_cpu < 0 or paths.numactl is None:
        raise RunnerError("native CXL role placement is incomplete")
    return [
        str(paths.numactl),
        f"--physcpubind={physical_cpu}",
        f"--membind={args.memory_node}",
        "--",
    ]


def physical_cpu_set_prefix(
    args: argparse.Namespace, paths: RuntimePaths, physical_cpus: tuple[int, ...]
) -> list[str]:
    if len(physical_cpus) == 1:
        return physical_cpu_prefix(args, paths, physical_cpus[0])
    if getattr(args, "serving_transport", "legacy") != "cxl" or paths.numactl is None:
        raise RunnerError("native CXL server CPU placement is incomplete")
    return [
        str(paths.numactl),
        f"--physcpubind={','.join(str(cpu) for cpu in physical_cpus)}",
        f"--membind={args.memory_node}",
        "--",
    ]


def provision_shared_region(path: Path, size: int) -> dict[str, Any]:
    if size <= 0 or size % EXTENT_PAGE_BYTES:
        raise RunnerError("shared CXL region size must be a positive 4 KiB multiple")
    descriptor = None
    try:
        descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        os.ftruncate(descriptor, size)
    except OSError as error:
        raise RunnerError(f"cannot provision fresh shared CXL region {path}: {error}") from error
    finally:
        if descriptor is not None:
            os.close(descriptor)
    status = path.stat()
    if not path.is_file() or path.is_symlink() or status.st_size != size:
        raise RunnerError("shared CXL region is not a regular file of the requested size")
    return {"path": str(path), "size": size, "sparse": True}


def diagnostic_client_environment(
    args: argparse.Namespace, environment: dict[str, str], diagnostic_index: int
) -> dict[str, str]:
    configured = dict(environment)
    if getattr(args, "serving_transport", "legacy") == "cxl":
        if not 0 <= diagnostic_index < CXL_DIAGNOSTIC_LANES:
            raise RunnerError("CXL diagnostic lane index is out of range")
        endpoint = args.mpi_ranks + diagnostic_index
        if endpoint >= serving_client_lane_count(args.serving_max_clients):
            raise RunnerError("CXL diagnostic endpoint is outside CLIENT_FS lanes")
        configured["LEGOFS_CLIENT_ENDPOINT_ID"] = str(endpoint)
    return configured


def server_environment(
    args: argparse.Namespace,
    paths: RuntimePaths,
    *,
    data_dir: Path,
    pool: Path,
    trace: Path,
    port: int | None = None,
) -> dict[str, str]:
    geometry = configured_pool_geometry(args)
    environment = clean_subprocess_env()
    environment.update(
        {
            "LEGOFS_BACKEND": "memory",
            "LEGOFS_DATA_DIR": str(data_dir),
            "LEGOFS_WAL": "1",
            "LEGOFS_DISABLE_WAL": "0",
            "LEGOFS_SNAPSHOT_EVERY": "1000000000",
            "LEGOFS_SERVER_ADDR": f"127.0.0.1:{args.server_port if port is None else port}",
            "LEGOFS_SERVER_RUNTIME_WORKERS": str(getattr(args, "server_runtime_workers", 4)),
            "LEGOFS_FABRIC_STAGED_IO": "0",
            "LEGOFS_LIFECYCLE_BLOB": "1",
            "LEGOFS_LIFECYCLE_DIRECT_FINAL": "1",
            "LEGOFS_LIFECYCLE_DIRECT_READ": "1",
            "LEGOFS_LIFECYCLE_COHERENT_READ_CACHE": "1",
            "LEGOFS_LIFECYCLE_CLEAN_FREE_POOL": "1",
            "LEGOFS_LIFECYCLE_DEVICE": str(pool),
            "LEGOFS_LIFECYCLE_POOL_SIZE": str(geometry.file_bytes),
            "LEGOFS_LIFECYCLE_MAX_EXTENTS": str(geometry.max_extents),
            "LEGOFS_LIFECYCLE_PACKED_SMALL_SEGMENTS": (
                "1" if geometry.layout_version == PACKED_POOL_LAYOUT_VERSION else "0"
            ),
            "LEGOFS_LIFECYCLE_SMALL_SEGMENT_COUNT": str(geometry.small_segment_count),
            "LEGOFS_START_MODE": "genesis",
            "LEGOFS_LIFECYCLE_FRESH_PROVISIONED": "functional_model_only",
            "LEGOFS_LIFECYCLE_PROVISIONING_GENERATION": "1",
            "LEGOFS_LIFECYCLE_FAILPOINTS": "0",
            "LEGOFS_LIFECYCLE_TRACE": str(trace),
            "LEGOFS_LIFECYCLE_TRACE_MODE": getattr(args, "lifecycle_trace", "full"),
            "LEGOFS_LIFECYCLE_RUN_ID": args.run_id,
            "LEGOFS_ROOT_UID": str(os.geteuid()),
            "LEGOFS_ROOT_GID": str(os.getegid()),
            "LEGOFS_ROOT_MODE": "0755",
            "RUST_LOG": "warn,tarpc=error",
        }
    )
    if getattr(args, "serving_transport", "legacy") == "cxl":
        region_bytes = args.region_size_gib * GIB
        environment.update(
            {
                "LEGOFS_SERVING_TRANSPORT": "cxl",
                "LEGOFS_LIFECYCLE_DURABILITY_PROFILE": args.durability_profile.replace("-", "_"),
                "LEGOFS_PAYLOAD_PERSISTENCE_OWNER": args.payload_persistence_owner.replace("-", "_"),
                "LEGOFS_WRITER_PERSIST_PROVIDER": "msync",
                "LEGOFS_LIFECYCLE_CLOSE_BATCH": "1" if args.close_batch_mode == "batched" else "0",
                "LEGOFS_SNAPSHOT_INTERVAL_SECS": "0",
                "LEGOFS_SERVING_CURSOR_MODE": args.serving_cursor_mode,
                "LEGOFS_SERVING_CQ_WAIT_MODE": args.serving_cq_wait_mode,
                "LEGOFS_SERVING_AUTHORITY_WAIT_MODE": getattr(args, "serving_authority_wait_mode", "timer_sleep"),
                "LEGOFS_SERVING_MAX_CLIENTS": str(args.serving_max_clients),
                "LEGOFS_LIFECYCLE_REGION_SIZE": str(region_bytes),
                "LEGOFS_CXL_MAP_ALIGNMENT": str(EXTENT_PAGE_BYTES),
                "LEGOFS_SERVER_COUNT": "1",
                "LEGOFS_SERVER_INDEX": "0",
                "LEGOFS_CLUSTER_GENERATION": "1",
                "LEGOFS_LOG_STREAM_GENERATION": "1",
                "LEGOFS_START_MODE": "genesis",
                "LEGOFS_LIFECYCLE_BLOB": "0",
                "LEGOFS_LIFECYCLE_DIRECT_REQUIRED": "1",
                "LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED": "1",
                "LEGOFS_LIFECYCLE_DEVICE_REQUIRED": "1",
                "LEGOFS_LIFECYCLE_REGULAR_FILE_MODEL": "1",
                "LEGOFS_LIFECYCLE_POOL_OFFSET": "0",
                "LEGOFS_LIFECYCLE_POOL_SIZE": str(region_bytes),
                "RUST_LOG": "warn,legofs_server=info,tarpc=error",
            }
        )
    return environment


def client_environment(
    args: argparse.Namespace,
    paths: RuntimePaths,
    *,
    base_path: Path,
    pool: Path | None = None,
    pools: list[Path] | None = None,
    posix_trace_dir: Path | None,
) -> dict[str, str]:
    geometry = configured_pool_geometry(args)
    environment = clean_subprocess_env()
    coherent_read_cache = getattr(args, "client_read_cache", "on") == "on"
    configured_pools = pools if pools is not None else ([pool] if pool is not None else [])
    if len(configured_pools) != args.server_count:
        raise RunnerError("client lifecycle pools must match the server count")
    ports = [args.server_port + server for server in range(args.server_count)]
    environment.update(
        {
            "LEGOFS_SERVERS": ",".join(f"127.0.0.1:{port}" for port in ports),
            "LEGOFS_BASE_PATH": str(base_path),
            "LEGOFS_DISTRIBUTOR": "consistent",
            "LEGOFS_FSYNC_ON_CLOSE": "1",
            "LEGOFS_TRACK_OPEN_SET": "1",
            "LEGOFS_POSIX_DATA_PATH": "lifecycle",
            "LEGOFS_FABRIC_STAGED_IO": "0",
            "LEGOFS_DISABLE_FABRIC_MMAP": "0",
            "LEGOFS_LIFECYCLE_DIRECT_FINAL": "1",
            "LEGOFS_LIFECYCLE_DIRECT_READ": "1",
            "LEGOFS_LIFECYCLE_COHERENT_PUBLICATION": "1",
            "LEGOFS_LIFECYCLE_COHERENT_READ_CACHE": "1" if coherent_read_cache else "0",
            "LEGOFS_LIFECYCLE_PACKED_SMALL_SEGMENTS": (
                "1" if geometry.layout_version == PACKED_POOL_LAYOUT_VERSION else "0"
            ),
            "LEGOFS_LIFECYCLE_READ_CACHE_ENTRIES": str(
                getattr(args, "read_cache_entries", DEFAULT_READ_CACHE_ENTRIES)
            ),
            "LEGOFS_LIFECYCLE_WRITE_ARENA_SLOTS": str(
                getattr(args, "write_arena_slots", DEFAULT_WRITE_ARENA_SLOTS)
            ),
            # libsyscall_intercept patches libc by default. IO500 and its
            # dependencies may also contain direct syscall instructions, so
            # strict coverage patches every initially loaded object. The
            # backend aborts during patching if any such site cannot be
            # redirected; silently running that call against the host kernel
            # is not an acceptable benchmark fallback.
            "INTERCEPT_ALL_OBJS": "1",
            "RUST_LOG": "warn,tarpc=error",
        }
    )
    if getattr(args, "serving_transport", "legacy") == "cxl":
        region_bytes = args.region_size_gib * GIB
        environment.update(
            {
                "LEGOFS_SERVING_TRANSPORT": "cxl",
                "LEGOFS_LIFECYCLE_DURABILITY_PROFILE": args.durability_profile.replace("-", "_"),
                "LEGOFS_PAYLOAD_PERSISTENCE_OWNER": args.payload_persistence_owner.replace("-", "_"),
                "LEGOFS_WRITER_PERSIST_PROVIDER": "msync",
                "LEGOFS_LIFECYCLE_CLOSE_BATCH": "1" if args.close_batch_mode == "batched" else "0",
                "LEGOFS_SNAPSHOT_INTERVAL_SECS": "0",
                "LEGOFS_SERVING_CURSOR_MODE": args.serving_cursor_mode,
                "LEGOFS_SERVING_CQ_WAIT_MODE": args.serving_cq_wait_mode,
                "LEGOFS_SERVING_MAX_CLIENTS": str(args.serving_max_clients),
                "LEGOFS_LIFECYCLE_REGION_SIZE": str(region_bytes),
                "LEGOFS_CXL_MAP_ALIGNMENT": str(EXTENT_PAGE_BYTES),
                "LEGOFS_SERVER_COUNT": "1",
                "LEGOFS_CLUSTER_GENERATION": "1",
                "LEGOFS_LOG_STREAM_GENERATION": "1",
                "LEGOFS_LIFECYCLE_BLOB": "0",
                "LEGOFS_LIFECYCLE_DIRECT_REQUIRED": "1",
                "LEGOFS_LIFECYCLE_DIRECT_READ_REQUIRED": "1",
                "LEGOFS_LIFECYCLE_DEVICE_REQUIRED": "1",
                "LEGOFS_LIFECYCLE_REGULAR_FILE_MODEL": "1",
                "LEGOFS_LIFECYCLE_DEVICES": ",".join(
                    str(configured_pool) for configured_pool in configured_pools
                ),
            }
        )
    elif len(configured_pools) == 1:
        environment["LEGOFS_LIFECYCLE_DEVICE"] = str(configured_pools[0])
    else:
        environment["LEGOFS_LIFECYCLE_DEVICES"] = ",".join(
            str(configured_pool) for configured_pool in configured_pools
        )
    if posix_trace_dir is not None:
        environment["LEGOFS_POSIX_TRACE_DIR"] = str(posix_trace_dir)
    library_path = str(paths.intercept.parent)
    existing = os.environ.get("LD_LIBRARY_PATH")
    environment["LD_LIBRARY_PATH"] = (
        library_path if not existing else f"{library_path}:{existing}"
    )
    return environment


def wait_for_server(process: subprocess.Popen[Any], port: int, timeout: int = 30) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RunnerError(f"LegoFS server exited during startup rc={process.returncode}")
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.settimeout(0.2)
            if probe.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.1)
    raise RunnerError(f"LegoFS server did not listen on port {port}")


def parse_cxl_server_layout(text: str) -> dict[str, int]:
    matches = list(CXL_SERVER_LAYOUT_PATTERN.finditer(text))
    if len(matches) != 1:
        raise RunnerError(
            f"expected exactly one CXL bootstrap-bound layout marker, found {len(matches)}"
        )
    authority, pool_offset, pool_length = (
        int(value, 10) for value in matches[0].groups()
    )
    if authority != 0:
        raise RunnerError("native CXL server did not publish authority zero")
    if (
        pool_offset <= 0
        or pool_length <= 0
        or pool_offset % EXTENT_PAGE_BYTES
        or pool_length % EXTENT_PAGE_BYTES
    ):
        raise RunnerError("CXL data-pool partition is not a positive page-aligned range")
    return {"data_pool_offset": pool_offset, "data_pool_length": pool_length}


def wait_for_cxl_server_layout(
    process: subprocess.Popen[Any], log: Path, region_bytes: int, timeout: int = 30
) -> dict[str, int]:
    deadline = time.monotonic() + timeout
    last_text = ""
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RunnerError(f"LegoFS CXL server exited during startup rc={process.returncode}")
        try:
            last_text = log.read_text(encoding="utf-8", errors="replace")
        except FileNotFoundError:
            last_text = ""
        if CXL_SERVER_LAYOUT_PATTERN.search(last_text):
            layout = parse_cxl_server_layout(last_text)
            end = layout["data_pool_offset"] + layout["data_pool_length"]
            if end != region_bytes:
                raise RunnerError("CXL data-pool partition does not end at the shared region")
            return layout
        time.sleep(0.05)
    raise RunnerError("LegoFS CXL server did not publish a serving layout marker")


def stop_owned_process(process: subprocess.Popen[Any] | None, timeout: int = 10) -> dict[str, Any]:
    if process is None:
        return {"pid": None, "rc": None, "absent": True}
    pid = process.pid
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=timeout)
    return {"pid": pid, "rc": process.returncode, "absent": not Path(f"/proc/{pid}").exists()}


def run_inspector(
    args: argparse.Namespace,
    paths: RuntimePaths,
    environment: dict[str, str],
    output_path: Path,
) -> dict[str, Any]:
    command = [*numa_prefix(args, paths), str(paths.inspector)]
    inspect_env = dict(environment)
    inspect_env["LEGOFS_BENCH_MODE"] = "inspect"
    result = command_result(command, env=inspect_env, timeout=120)
    output_path.write_text(result["stdout"], encoding="utf-8")
    output_path.with_suffix(".stderr").write_text(result["stderr"], encoding="utf-8")
    if result["rc"] != 0:
        raise RunnerError(f"lifecycle inspector failed rc={result['rc']}")
    return parse_inspection(result["stdout"])


def run_directory_smoke(
    args: argparse.Namespace,
    paths: RuntimePaths,
    environment: dict[str, str],
    base_path: Path,
    output_path: Path,
) -> dict[str, Any]:
    smoke_environment = dict(environment)
    smoke_environment.pop("LEGOFS_POSIX_TRACE_DIR", None)
    intercept_executable = str(Path(sys.executable).resolve())
    if getattr(args, "serving_transport", "legacy") == "cxl":
        command = [
            *numa_prefix(args, paths),
            str(paths.env),
            f"LD_PRELOAD={paths.intercept}",
            f"LEGOFS_INTERCEPT_EXECUTABLE={intercept_executable}",
            sys.executable,
            str(paths.directory_smoke),
            str(base_path),
        ]
        smoke_environment.pop("LD_PRELOAD", None)
    else:
        command = [
            *numa_prefix(args, paths),
            sys.executable,
            str(paths.directory_smoke),
            str(base_path),
        ]
        smoke_environment["LD_PRELOAD"] = str(paths.intercept)
        smoke_environment["LEGOFS_INTERCEPT_EXECUTABLE"] = intercept_executable
    result = command_result(command, env=smoke_environment, timeout=120)
    output_path.write_text(result["stdout"], encoding="utf-8")
    output_path.with_suffix(".stderr").write_text(result["stderr"], encoding="utf-8")
    combined = result["stdout"] + result["stderr"]
    if result["rc"] != 0 or CLIENT_ERROR_PATTERN.search(combined):
        raise RunnerError(f"POSIX directory smoke failed rc={result['rc']}")
    records = [line for line in result["stdout"].splitlines() if line.strip()]
    if len(records) != 1:
        raise RunnerError("POSIX directory smoke did not emit exactly one record")
    try:
        record = json.loads(records[0])
    except json.JSONDecodeError as error:
        raise RunnerError(f"invalid POSIX directory smoke JSON: {error}") from error
    if (
        record.get("schema_version") != "legofs.posix.directory-smoke.v1"
        or record.get("entry") != "payload.bin"
        or record.get("size") != 0
        or record.get("cleaned") is not True
    ):
        raise RunnerError(f"unexpected POSIX directory smoke record: {record}")
    return {"command": command, "record": record}


def parse_inspection(output: str) -> dict[str, Any]:
    lines = [line for line in output.splitlines() if line.startswith(INSPECTION_PREFIX)]
    if not lines:
        raise RunnerError("lifecycle inspection emitted no server records")
    records = []
    for line in lines:
        try:
            record = json.loads(line[len(INSPECTION_PREFIX) :])
        except json.JSONDecodeError as error:
            raise RunnerError(f"invalid lifecycle inspection JSON: {error}") from error
        if record.get("schema_version") != "legofs.lifecycle.inspection.v1":
            raise RunnerError("unexpected lifecycle inspection schema")
        if not isinstance(record.get("server"), int):
            raise RunnerError("lifecycle inspection lacks a numeric server index")
        if not isinstance(record.get("fabric"), dict) or not isinstance(record.get("audit"), dict):
            raise RunnerError("lifecycle inspection lacks fabric or audit data")
        records.append(record)
    records.sort(key=lambda record: record["server"])
    if [record["server"] for record in records] != list(range(len(records))):
        raise RunnerError("lifecycle inspection server indices are not contiguous")
    if len(records) == 1:
        return records[0]

    fabric: Counter[str] = Counter()
    audit: dict[str, Any] = {}
    extent_states: dict[str, str] = {}
    epoch_fields = {"server_epoch", "layout_epoch", "namespace_epoch", "metadata_lsn"}
    for record in records:
        for key, value in record["fabric"].items():
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise RunnerError(f"invalid fabric counter {key}: {value!r}")
            fabric[key] += value
        for key, value in record["audit"].items():
            if key == "extent_states":
                if not isinstance(value, dict):
                    raise RunnerError("invalid lifecycle extent state map")
                extent_states.update(
                    {f"{record['server']}:{extent}": state for extent, state in value.items()}
                )
            elif isinstance(value, bool):
                audit[key] = bool(audit.get(key, False) or value)
            elif isinstance(value, int) and value >= 0:
                if key in epoch_fields:
                    audit[key] = max(int(audit.get(key, 0)), value)
                else:
                    audit[key] = int(audit.get(key, 0)) + value
            else:
                raise RunnerError(f"invalid lifecycle audit field {key}: {value!r}")
    audit["extent_states"] = extent_states
    return {
        "schema_version": "legofs.lifecycle.inspection.aggregate.v1",
        "server": "aggregate",
        "fabric": dict(fabric),
        "audit": audit,
        "servers": records,
    }


def inspection_servers(record: dict[str, Any]) -> list[dict[str, Any]]:
    servers = record.get("servers")
    return servers if isinstance(servers, list) else [record]


def aggregate_pool_snapshots(snapshots: list[dict[str, int]]) -> dict[str, Any]:
    if len(snapshots) == 1:
        return snapshots[0]
    return {
        "servers": snapshots,
        "allocated_pages": sum(snapshot["allocated_pages"] for snapshot in snapshots),
        "live_extents": sum(snapshot["live_extents"] for snapshot in snapshots),
        "file_size": sum(snapshot["file_size"] for snapshot in snapshots),
    }


def counter_value(record: dict[str, Any], key: str) -> int:
    value = record.get(key)
    if not isinstance(value, int) or value < 0:
        raise RunnerError(f"invalid non-negative counter {key}: {value!r}")
    return value


def validate_fresh_inspection(record: dict[str, Any]) -> None:
    fabric = record["fabric"]
    audit = record["audit"]
    for key in (
        *LEGACY_COUNTERS,
        "staged_read_ops",
        "staged_write_ops",
        "trusted_direct_read_ops",
        "trusted_direct_write_ops",
        "blob_read_ops",
        "blob_write_ops",
    ):
        if counter_value(fabric, key) != 0:
            raise RunnerError(f"fresh server already has data-path activity: {key}")
    for key in (
        "published_ranges",
        "pending_operations",
        "pending_arena_slots",
        "quarantined_extents",
        "reusable_extents",
        "backend_live_extents",
    ):
        if counter_value(audit, key) != 0:
            raise RunnerError(f"fresh lifecycle namespace is not empty: {key}")
    if audit.get("extent_states") != {}:
        raise RunnerError("fresh lifecycle namespace already contains extents")


def validate_final_inspection(
    record: dict[str, Any],
    write_arena_slots: int = 0,
    max_extents: int = LIFECYCLE_MAX_EXTENTS,
    trace_enabled: bool = True,
) -> dict[str, Any]:
    fabric = record["fabric"]
    audit = record["audit"]
    for key in LEGACY_COUNTERS:
        if counter_value(fabric, key) != 0:
            raise RunnerError(f"lifecycle route used a legacy data RPC: {key}")
    if counter_value(fabric, "trusted_direct_write_ops") <= 0:
        raise RunnerError("lifecycle route recorded no direct candidate writes")
    if counter_value(fabric, "trusted_direct_write_bytes") <= 0:
        raise RunnerError("lifecycle route recorded no direct candidate bytes")
    if (
        counter_value(fabric, "trusted_direct_read_ops") <= 0
        or counter_value(fabric, "trusted_direct_read_bytes") <= 0
    ):
        raise RunnerError("lifecycle route recorded no direct published reads")
    if write_arena_slots == 0 and (
        counter_value(fabric, "blob_write_ops") <= 0
        or counter_value(fabric, "blob_write_bytes") <= 0
    ):
        raise RunnerError("baseline workload recorded no small-range Blob writes")
    if (
        counter_value(fabric, "blob_read_ops") != 0
        or counter_value(fabric, "blob_read_bytes") != 0
    ):
        raise RunnerError("direct lifecycle workload copied read payload through Blob RPC")
    if write_arena_slots != 0 and (
        counter_value(fabric, "blob_write_ops") != 0
        or counter_value(fabric, "blob_write_bytes") != 0
    ):
        raise RunnerError("direct lifecycle workload copied write payload through Blob RPC")
    for key in ("staged_read_ops", "staged_write_ops"):
        if counter_value(fabric, key) != 0:
            raise RunnerError(f"lifecycle workload used an unintended data path: {key}")
    for key in ("pending_operations", "pending_arena_slots", "quarantined_extents"):
        if counter_value(audit, key) != 0:
            raise RunnerError(f"final lifecycle audit is not quiescent: {key}")
    trace_events = counter_value(audit, "trace_events")
    if trace_enabled and trace_events <= 0:
        raise RunnerError("trace-enabled workload emitted no lifecycle trace evidence")
    if not trace_enabled and trace_events != 0:
        raise RunnerError("trace-disabled workload unexpectedly emitted lifecycle events")
    if counter_value(audit, "trace_barriers") != 0 or audit.get("trace_durable") is not False:
        raise RunnerError("normal performance workload used per-event durable tracing")
    live = counter_value(audit, "backend_live_extents")
    if live <= 0 or live > max_extents * len(inspection_servers(record)):
        raise RunnerError("final lifecycle extent count is outside the bounded pool")
    states = audit.get("extent_states")
    if not isinstance(states, dict) or len(states) < live:
        raise RunnerError("lifecycle state has fewer extents than the backend")
    unsafe = {
        str(extent): state
        for extent, state in states.items()
        if state not in ("published", "retired", "free")
    }
    if unsafe:
        raise RunnerError(f"final lifecycle audit contains unsafe extent states: {unsafe}")
    reusable = counter_value(audit, "reusable_extents")
    free = sum(state == "free" for state in states.values())
    if free != reusable:
        raise RunnerError("logical free extents disagree with the reusable set")
    return {"fabric": fabric, "audit": audit}


def validate_current_protocol(record: dict[str, Any]) -> dict[str, Any]:
    rows = []
    for server in inspection_servers(record):
        audit = server["audit"]
        if audit.get("payload_persistence_owner") != "WRITER_RECEIPT":
            raise RunnerError("current protocol did not use writer receipts")
        created = counter_value(audit, "deferred_payload_dependencies_created")
        completed = counter_value(audit, "deferred_payload_dependencies_completed")
        writer = counter_value(audit, "writer_payload_dependencies_completed")
        accepted = counter_value(audit, "host_persist_receipts_accepted")
        if created <= 0 or created != completed or writer != completed or accepted < writer:
            raise RunnerError("writer payload dependency accounting is not closed")
        for key in ("pending_payload_dependencies", "pending_payload_bytes", "host_persist_receipts_rejected", "host_persist_receipts_duplicate"):
            if counter_value(audit, key) != 0:
                raise RunnerError(f"writer receipt protocol has nonzero {key}")
        visibility = audit.get("visibility_durability", {})
        if visibility.get("provider_profile") != "COHERENT_SEAL_NO_WRITEBACK":
            raise RunnerError("current protocol visibility profile changed")
        if counter_value(visibility, "v_to_d_lag") != 0 or counter_value(visibility, "visible_sequence") != counter_value(visibility, "durable_sequence"):
            raise RunnerError("current protocol has an unclosed durable prefix")
        rows.append({"dependencies_created": created, "dependencies_completed": completed,
                     "writer_completed": writer, "receipts_accepted": accepted,
                     "visible_sequence": visibility["visible_sequence"], "durable_sequence": visibility["durable_sequence"]})
    return {"accepted": True, "servers": rows}


def decode_pool_header(
    prefix: bytes,
    file_size: int,
    geometry: PoolGeometry = DEFAULT_POOL_GEOMETRY,
) -> dict[str, int]:
    if len(prefix) < 128:
        raise RunnerError("lifecycle pool header is truncated")
    magic, version = struct.unpack_from("<II", prefix, 0)
    page_size, descriptor_size = struct.unpack_from("<II", prefix, 16)
    descriptor_count = struct.unpack_from("<Q", prefix, 24)[0]
    header_bytes = struct.unpack_from("<Q", prefix, 32)[0]
    data_bytes = struct.unpack_from("<Q", prefix, 40)[0]
    next_descriptor = struct.unpack_from("<Q", prefix, 48)[0]
    allocated_pages = struct.unpack_from("<Q", prefix, 56)[0]
    live_extents = struct.unpack_from("<Q", prefix, 64)[0]
    publication_descriptor_offset = struct.unpack_from("<Q", prefix, 104)[0]
    publication_descriptor_size = struct.unpack_from("<Q", prefix, 112)[0]
    publication_descriptor_count = struct.unpack_from("<Q", prefix, 120)[0]
    expected = {
        "magic": 0xBADF5C01,
        "version": geometry.layout_version,
        "page_size": EXTENT_PAGE_BYTES,
        "descriptor_size": EXTENT_DESCRIPTOR_BYTES,
        "descriptor_count": geometry.descriptor_count,
        "header_bytes": geometry.header_bytes,
        "data_bytes": geometry.data_bytes,
        "file_size": geometry.file_bytes,
        "publication_descriptor_offset": geometry.publication_descriptor_offset,
        "publication_descriptor_size": PUBLICATION_DESCRIPTOR_BYTES,
        "publication_descriptor_count": geometry.publication_descriptor_count,
    }
    actual = {
        "magic": magic,
        "version": version,
        "page_size": page_size,
        "descriptor_size": descriptor_size,
        "descriptor_count": descriptor_count,
        "header_bytes": header_bytes,
        "data_bytes": data_bytes,
        "file_size": file_size,
        "publication_descriptor_offset": publication_descriptor_offset,
        "publication_descriptor_size": publication_descriptor_size,
        "publication_descriptor_count": publication_descriptor_count,
    }
    if geometry.layout_version == PACKED_POOL_LAYOUT_VERSION:
        if len(prefix) < 184:
            raise RunnerError("packed lifecycle pool header is truncated")
        packed_actual = {
            "small_segment_count": struct.unpack_from("<Q", prefix, 128)[0],
            "small_segment_bytes": struct.unpack_from("<Q", prefix, 136)[0],
            "small_cell_count": struct.unpack_from("<Q", prefix, 144)[0],
            "small_area_offset": struct.unpack_from("<Q", prefix, 152)[0],
            "small_area_bytes": struct.unpack_from("<Q", prefix, 160)[0],
            "general_data_offset": struct.unpack_from("<Q", prefix, 168)[0],
            "format_checksum": struct.unpack_from("<Q", prefix, 176)[0],
        }
        packed_expected = {
            "small_segment_count": geometry.small_segment_count,
            "small_segment_bytes": geometry.small_segment_bytes,
            "small_cell_count": geometry.small_cell_count,
            "small_area_offset": geometry.small_area_offset,
            "small_area_bytes": geometry.small_area_bytes,
            "general_data_offset": geometry.general_data_offset,
            "format_checksum": geometry.format_checksum,
        }
        actual.update(packed_actual)
        expected.update(packed_expected)
    if actual != expected:
        raise RunnerError(f"lifecycle pool geometry changed: {actual} != {expected}")
    return {
        **actual,
        "next_descriptor": next_descriptor,
        "allocated_pages": allocated_pages,
        "live_extents": live_extents,
    }


def pool_snapshot(
    path: Path,
    geometry: PoolGeometry = DEFAULT_POOL_GEOMETRY,
    *,
    pool_offset: int = 0,
    pool_length: int | None = None,
) -> dict[str, int]:
    if not path.is_file() or path.is_symlink():
        raise RunnerError(f"lifecycle pool is not a regular file: {path}")
    region_file_size = path.stat().st_size
    effective_length = region_file_size - pool_offset if pool_length is None else pool_length
    if (
        pool_offset < 0
        or pool_offset % EXTENT_PAGE_BYTES
        or effective_length <= 0
        or effective_length % EXTENT_PAGE_BYTES
        or pool_offset + effective_length > region_file_size
    ):
        raise RunnerError("lifecycle pool window is outside the shared region")
    with path.open("rb", buffering=0) as source:
        source.seek(pool_offset)
        prefix = source.read(184)
    record = decode_pool_header(prefix, effective_length, geometry)
    record.update(
        {
            "pool_offset": pool_offset,
            "pool_length": effective_length,
            "region_file_size": region_file_size,
        }
    )
    return record


def parse_trace(path: Path, run_id: str) -> dict[str, Any]:
    events: list[dict[str, Any]] = []
    for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        try:
            event = json.loads(line)
        except json.JSONDecodeError as error:
            raise RunnerError(f"invalid lifecycle trace line {line_number}: {error}") from error
        if event.get("schema_version") != "legofs.lifecycle.v1":
            raise RunnerError(f"unexpected lifecycle trace schema at line {line_number}")
        if event.get("run_id") != run_id:
            raise RunnerError(f"unexpected lifecycle run ID at line {line_number}")
        if (
            event.get("fault_seed")
            or event.get("fault_trigger_limit")
            or event.get("event") == "fault_trigger"
            or str(event.get("error", "")).startswith("injected_")
        ):
            raise RunnerError("fault injection appeared inside the IO500 workload")
        events.append(event)
    if not events:
        raise RunnerError("lifecycle trace is empty")
    sequences = [event.get("seq") for event in events]
    if sequences != list(range(1, len(events) + 1)):
        raise RunnerError("lifecycle trace sequence is not contiguous")
    counts = Counter(str(event.get("event")) for event in events)
    for name in REQUIRED_TRACE_EVENTS:
        if counts[name] <= 0:
            raise RunnerError(f"lifecycle trace lacks required event: {name}")
    if counts["store"] + counts["store_direct"] <= 0:
        raise RunnerError("lifecycle trace lacks a store event")
    if counts["store_direct"] <= 0:
        raise RunnerError("lifecycle trace lacks a direct candidate store")
    for event in events:
        if event.get("event") == "store_direct" and not event.get("fenced"):
            raise RunnerError("direct candidate store lacks trusted-unmap fence evidence")

    by_operation: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for event in events:
        op_id = event.get("op_id")
        if isinstance(op_id, int) and op_id > 0:
            by_operation[op_id].append(event)
    published = 0
    for op_id, operation_events in by_operation.items():
        names = [str(event.get("event")) for event in operation_events]
        if "publish" not in names:
            continue
        published += 1
        cursor = -1

        def advance(required: str, accepted: tuple[str, ...] | None = None) -> int:
            choices = accepted or (required,)
            indexes = [
                index
                for index, name in enumerate(names)
                if name in choices and index > cursor
            ]
            if not indexes:
                raise RunnerError(
                    f"published lifecycle operation {op_id} lacks ordered {required} evidence"
                )
            return indexes[0]

        small_grant = None
        if "grant_small_cell" in names:
            cursor = advance("grant_small_cell")
            small_grant = operation_events[cursor]
            cursor = advance("store_direct_begin")
            begin = operation_events[cursor]
            for key in ("op_id", "owner", "extent_id", "extent_generation", "lease_epoch", "mapping_offset", "mapping_length"):
                value = small_grant.get(key)
                if not isinstance(value, int) or isinstance(value, bool) or value <= 0 or begin.get(key) != value:
                    raise RunnerError(f"packed lifecycle operation {op_id} has mismatched grant {key}")
        else:
            cursor = advance("reserve")
            cursor = advance("prepare")
        store_index = advance("store", ("store", "store_direct"))
        if small_grant is not None and names[store_index] != "store_direct":
            raise RunnerError(f"packed lifecycle operation {op_id} did not store directly")
        if names[store_index] == "store_direct" and small_grant is None:
            grants = [
                index for index, name in enumerate(names)
                if name == "grant_direct" and cursor < index < store_index
            ]
            if not grants:
                raise RunnerError(f"published lifecycle operation {op_id} lacks an ordered direct grant")
        cursor = store_index
        for required in ("persist", "commit", "publish"):
            cursor = advance(required)
        publish_event = operation_events[cursor]
        if publish_event.get("result") != "success" or not publish_event.get("published"):
            raise RunnerError(f"operation {op_id} has a non-successful publish record")
    if published <= 0:
        raise RunnerError("lifecycle trace has no successful published operation")
    result_counts = Counter(str(event.get("result")) for event in events)
    controlled_outcomes: Counter[str] = Counter()
    for event in events:
        name = str(event.get("event"))
        result_name = str(event.get("result"))
        error_name = str(event.get("error", ""))
        fault_point = str(event.get("fault_point", ""))
        controlled = False
        if result_name == "conflict":
            controlled = name == "reserve_rejected" and (
                (error_name == "range_conflict" and fault_point == "")
                or (
                    error_name == "file_destructive_transition"
                    and fault_point == "destructive_transition"
                )
            )
        elif result_name == "stale":
            controlled = (
                name == "reserve_rejected"
                and error_name == "range_generation_mismatch"
                and fault_point == ""
            ) or (
                name == "destructive_quarantine"
                and error_name == "truncate_in_progress"
                and fault_point == "truncate_in_progress"
            ) or (
                name in ("truncate_retire", "truncate_quarantine")
                and error_name == "layout_destroyed"
                and fault_point == "truncate"
            ) or (
                name in ("unlink_retire", "unlink_quarantine")
                and error_name == "file_unlinked"
                and fault_point == "unlink"
            )
        if result_name in ("conflict", "stale"):
            if not controlled:
                raise RunnerError(
                    "lifecycle trace contains an unexpected controlled outcome: "
                    f"event={name}, result={result_name}, error={error_name}, "
                    f"fault_point={fault_point}"
                )
            controlled_outcomes[f"{result_name}:{error_name}"] += 1
            continue
        if result_name not in ("pending", "success"):
            raise RunnerError(
                "lifecycle trace contains an unexpected terminal outcome: "
                f"event={name}, result={result_name}, error={error_name}"
            )
        informational_error = (
            name == "server_restart"
            and result_name == "success"
            and fault_point == "server_restart"
            and re.fullmatch(r"server_epoch:\d+->\d+", error_name) is not None
        ) or (
            name == "rename"
            and result_name == "success"
            and fault_point == "rename"
            and error_name == "stable_file_id_preserved"
        ) or (
            name == "fence"
            and result_name == "success"
            and fault_point == "revoke_fence"
            and error_name == "no_mmap_server_fence"
        ) or (
            name == "grant_direct_read"
            and result_name == "success"
            and fault_point == ""
            and error_name == "read_only"
        ) or (
            name in ("release_direct_read", "replay_release_direct_read")
            and result_name == "success"
            and fault_point == ""
            and error_name
            in (
                "unmap_ack_not_revoke",
                "trusted_unmap_complete",
                "unmap_incomplete_guarded",
            )
        )
        if error_name and not informational_error:
            raise RunnerError(
                "lifecycle trace contains an unexpected diagnostic: "
                f"event={name}, result={result_name}, error={error_name}"
            )
    return {
        "event_count": len(events),
        "operation_count": len(by_operation),
        "published_operations": published,
        "event_counts": dict(sorted(counts.items())),
        "result_counts": dict(sorted(result_counts.items())),
        "controlled_outcomes": dict(sorted(controlled_outcomes.items())),
    }


CURRENT_POSIX_ADDITIONAL_COUNTERS = frozenset({
    "direct_ro_close_commands_elided",
    "direct_ro_epoch_acquires",
    "direct_ro_epoch_releases",
    "direct_ro_layout_entries_loaded",
    "direct_ro_layout_roots_loaded",
    "direct_ro_open_attempts",
    "direct_ro_open_commands_elided",
    "direct_ro_open_fallbacks",
    "direct_ro_open_hits",
    "read_ns",
    "small_segment_cache_hits",
    "small_segment_dynamic_mmap_calls",
    "small_segment_dynamic_mmap_ns",
    "small_segment_mapped_owner_segments",
    "small_segment_protection_calls",
    "small_segment_protection_ns",
    "write_ns",
    "writer_host_authority_apply_wait_ns",
    "writer_host_authority_apply_wait_polls",
    "writer_host_cohort_jobs",
    "writer_host_local_clean_ns",
    "writer_host_local_drain_ns",
    "writer_host_local_persist_bytes",
    "writer_host_local_persist_ns",
    "writer_host_local_persist_ranges",
    "writer_host_max_cohort_jobs",
    "writer_host_max_pending_bytes",
    "writer_host_max_pending_jobs",
    "writer_host_msync_persist_jobs",
    "writer_host_persist_cohorts",
    "writer_host_persist_jobs_completed",
    "writer_host_persist_jobs_failed",
    "writer_host_persist_jobs_queued",
    "writer_host_pipeline_drain_wait_ns",
    "writer_host_pipeline_drain_waits",
    "writer_host_provider_drains",
    "writer_host_queue_wait_ns",
    "writer_host_receipt_batches_submitted",
    "writer_host_receipt_items_submitted",
    "writer_host_receipt_submit_ns",
    "writer_host_zicbom_persist_jobs",
})

RETAINED_WRITE_MAPPING_COUNTERS = frozenset({
    "direct_write_region_mmap_calls",
    "direct_write_region_view_calls",
})

POSIX_MAX_COUNTERS = frozenset({
    "read_max_bytes",
    "write_max_bytes",
    "writer_host_max_cohort_jobs",
    "writer_host_max_pending_bytes",
    "writer_host_max_pending_jobs",
})


def parse_posix_summaries(directory: Path, mpi_ranks: int = 2) -> dict[str, Any]:
    files = sorted(directory.glob("posix-path-*.json"))
    expected_ranks = set(range(mpi_ranks))
    if len(files) < mpi_ranks:
        raise RunnerError(
            f"expected POSIX summaries for {mpi_ranks} MPI ranks, found {len(files)}"
        )
    aggregate: Counter[str] = Counter()
    rank_aggregates: dict[int, Counter[str]] = {
        rank: Counter() for rank in expected_ranks
    }
    active_file_counts: Counter[int] = Counter()
    identities: set[tuple[int, int, int]] = set()
    ranks: set[int] = set()
    records = []
    required_keys = {
        "open_ops",
        "realpath_ops",
        "read_ops",
        "read_bytes",
        "read_size_le_4k_ops",
        "read_size_4k_to_64k_ops",
        "read_size_64k_to_1m_ops",
        "read_size_gt_1m_ops",
        "read_max_bytes",
        "write_ops",
        "write_bytes",
        "write_size_le_4k_ops",
        "write_size_4k_to_64k_ops",
        "write_size_64k_to_1m_ops",
        "write_size_gt_1m_ops",
        "write_max_bytes",
        "sync_ops",
        "close_ops",
        "rename_ops",
        "truncate_ops",
        "unlink_ops",
        "direct_read_cache_hits",
        "direct_read_cache_misses",
        "direct_read_cache_cold_bypasses",
        "direct_read_cache_invalidations",
        "direct_read_descriptor_loads",
        "direct_read_data_maps",
        "direct_read_region_mmap_calls",
        "direct_read_dynamic_mmap_calls",
        "direct_read_acquire_rpcs",
        "direct_read_acquire_ns",
        "direct_read_release_rpcs",
        "direct_read_release_leases",
        "direct_read_release_ns",
        "direct_read_snapshot_acquire_rpcs",
        "direct_read_snapshot_entries",
        "direct_read_snapshot_acquire_ns",
        "direct_read_snapshot_release_rpcs",
        "direct_read_snapshot_release_ns",
        "lifecycle_metadata_lookup_rpcs",
        "lifecycle_metadata_lookup_ns",
        "lifecycle_metadata_update_rpcs",
        "lifecycle_metadata_update_ns",
        "lifecycle_metadata_readback_rpcs",
        "lifecycle_metadata_readback_ns",
        "lifecycle_file_info_rpcs",
        "lifecycle_file_info_ns",
        "lifecycle_operation_id_grant_rpcs",
        "lifecycle_operation_id_grant_ns",
        "lifecycle_blob_read_rpcs",
        "lifecycle_blob_read_ns",
        "lifecycle_blob_write_rpcs",
        "lifecycle_blob_write_ns",
        "lifecycle_direct_write_prepare_rpcs",
        "lifecycle_direct_write_prepare_ns",
        "lifecycle_direct_write_finish_rpcs",
        "lifecycle_direct_write_finish_ns",
        "lifecycle_write_arena_acquire_rpcs",
        "lifecycle_write_arena_acquire_ns",
        "lifecycle_write_arena_commit_rpcs",
        "lifecycle_write_arena_commit_ns",
        "lifecycle_write_arena_release_rpcs",
        "lifecycle_write_arena_release_ns",
    }
    disposition_keys = {
        "handled",
        "rejected",
        "non_legofs_forward",
        "forbidden_legofs_forward",
    }
    disposition_aggregate: Counter[str] = Counter()
    syscall_aggregate: dict[int, dict[str, Any]] = {}
    rank_dispositions: dict[int, Counter[str]] = {
        rank: Counter() for rank in expected_ranks
    }
    for path in files:
        record = read_json(path)
        if record.get("schema_version") not in {
            "legofs.posix.path-summary.v2",
            "legofs.posix.path-summary.v3",
            "legofs.posix.path-summary.v4",
        }:
            raise RunnerError(f"unexpected POSIX summary schema: {path}")
        pid = record.get("pid")
        tid = record.get("tid")
        owner = record.get("owner")
        mpi_rank = record.get("mpi_rank")
        if (
            not isinstance(pid, int)
            or not isinstance(tid, int)
            or tid <= 0
            or not isinstance(owner, int)
        ):
            raise RunnerError(f"invalid POSIX summary identity: {path}")
        if not isinstance(mpi_rank, int) or mpi_rank not in expected_ranks:
            raise RunnerError(f"invalid POSIX summary MPI rank: {path}")
        if record.get("intercept_enabled") is not True:
            raise RunnerError(f"POSIX summary lacks an enabled thread record: {path}")
        if (pid, tid, owner) in identities:
            raise RunnerError("duplicate POSIX summary identity")
        identities.add((pid, tid, owner))
        ranks.add(mpi_rank)
        stats = record.get("stats")
        expected_keys = required_keys | (
            CURRENT_POSIX_ADDITIONAL_COUNTERS
            if record["schema_version"] == "legofs.posix.path-summary.v4" else set()
        )
        # Accept the historical v4 set or its complete retained-mapping
        # extension. A partial pair or any other unknown field still fails.
        if (record["schema_version"] == "legofs.posix.path-summary.v4"
                and isinstance(stats, dict)
                and RETAINED_WRITE_MAPPING_COUNTERS.intersection(stats)):
            expected_keys |= RETAINED_WRITE_MAPPING_COUNTERS
        if not isinstance(stats, dict) or set(stats) != expected_keys:
            actual = set(stats) if isinstance(stats, dict) else set()
            raise RunnerError(
                f"POSIX summary has an unexpected counter set: {path}; "
                f"missing={sorted(expected_keys - actual)}, extra={sorted(actual - expected_keys)}"
            )
        for key, value in stats.items():
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise RunnerError(f"invalid POSIX counter {key} in {path}")
            if key in POSIX_MAX_COUNTERS:
                aggregate[key] = max(aggregate[key], value)
                rank_aggregates[mpi_rank][key] = max(rank_aggregates[mpi_rank][key], value)
            else:
                aggregate[key] += value
                rank_aggregates[mpi_rank][key] += value

        classification = record.get("syscall_classification")
        if not isinstance(classification, dict) or set(classification) != {
            "totals",
            "syscalls",
        }:
            raise RunnerError(f"invalid syscall classification record: {path}")
        totals = classification["totals"]
        syscalls = classification["syscalls"]
        if not isinstance(totals, dict) or set(totals) != disposition_keys:
            raise RunnerError(f"unexpected syscall disposition totals: {path}")
        if not isinstance(syscalls, list):
            raise RunnerError(f"invalid per-syscall disposition list: {path}")
        recomputed: Counter[str] = Counter()
        syscall_numbers: set[int] = set()
        for syscall in syscalls:
            if not isinstance(syscall, dict) or set(syscall) != {
                "number",
                "name",
                *disposition_keys,
            }:
                raise RunnerError(f"invalid per-syscall disposition row: {path}")
            number = syscall["number"]
            name = syscall["name"]
            if (
                not isinstance(number, int)
                or number in syscall_numbers
                or not isinstance(name, str)
                or not name
            ):
                raise RunnerError(f"invalid per-syscall identity: {path}")
            syscall_numbers.add(number)
            aggregate_row = syscall_aggregate.setdefault(
                number,
                {
                    "number": number,
                    "name": name,
                    **{key: 0 for key in disposition_keys},
                },
            )
            if aggregate_row["name"] != name:
                raise RunnerError(f"inconsistent syscall name for number {number}: {path}")
            row_total = 0
            for key in disposition_keys:
                value = syscall[key]
                if not isinstance(value, int) or value < 0:
                    raise RunnerError(f"invalid syscall disposition {key}: {path}")
                recomputed[key] += value
                aggregate_row[key] += value
                row_total += value
            if row_total <= 0:
                raise RunnerError(f"empty per-syscall disposition row: {path}")
        for key in disposition_keys:
            value = totals[key]
            if not isinstance(value, int) or value < 0 or value != recomputed[key]:
                raise RunnerError(f"inconsistent syscall disposition total {key}: {path}")
            disposition_aggregate[key] += value
            rank_dispositions[mpi_rank][key] += value
        if totals["forbidden_legofs_forward"] != 0:
            raise RunnerError(f"LegoFS-owned syscall escaped to host kernel: {path}")
        if any(stats.values()):
            active_file_counts[mpi_rank] += 1
            if totals["handled"] <= 0:
                raise RunnerError(f"active POSIX thread handled no LegoFS syscall: {path}")
        cxl_evidence = record.get("cxl_serving_evidence")
        endpoint = record.get("endpoint")
        if endpoint is None and record.get("schema_version") == "legofs.posix.path-summary.v4":
            lane_ids = {
                item.get("lane_id")
                for item in cxl_evidence or []
                if isinstance(item, dict)
            }
            if len(lane_ids) == 1:
                endpoint = lane_ids.pop()
        records.append(
            {
                "schema_version": record.get("schema_version"),
                "path": str(path),
                "pid": pid,
                "tid": tid,
                "owner": owner,
                "mpi_rank": mpi_rank,
                "endpoint": endpoint,
                "stats": stats,
                "syscall_classification": classification,
                "cxl_serving_evidence": cxl_evidence,
            }
        )
    if ranks != expected_ranks:
        raise RunnerError(
            f"POSIX summaries do not cover MPI ranks {sorted(expected_ranks)}: {sorted(ranks)}"
        )
    activity_keys = (
        "open_ops",
        "read_ops",
        "read_bytes",
        "write_ops",
        "write_bytes",
        "sync_ops",
        "close_ops",
        "unlink_ops",
    )
    for rank in sorted(expected_ranks):
        if active_file_counts[rank] <= 0:
            raise RunnerError(f"MPI rank {rank} has no active POSIX summary")
        for key in activity_keys:
            if rank_aggregates[rank][key] <= 0:
                raise RunnerError(
                    f"MPI rank {rank} produced no intercepted POSIX activity for {key}"
                )
    return {
        "schema_version": "legofs.posix.path-aggregate.v2",
        "file_count": len(files),
        "active_file_count": sum(active_file_counts.values()),
        "mpi_ranks": sorted(ranks),
        "aggregate": dict(sorted(aggregate.items())),
        "syscall_classification": dict(sorted(disposition_aggregate.items())),
        "syscalls": [syscall_aggregate[number] for number in sorted(syscall_aggregate)],
        "rank_aggregates": [
            {
                "mpi_rank": rank,
                "file_count": sum(record["mpi_rank"] == rank for record in records),
                "active_file_count": active_file_counts[rank],
                "threads": sorted(
                    {
                        (record["pid"], record["tid"])
                        for record in records
                        if record["mpi_rank"] == rank
                    }
                ),
                "stats": dict(sorted(rank_aggregates[rank].items())),
                "syscall_classification": dict(sorted(rank_dispositions[rank].items())),
            }
            for rank in sorted(expected_ranks)
        ],
        "records": records,
    }


def _nonnegative_integer(record: dict[str, Any], key: str, context: str) -> int:
    value = record.get(key)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise RunnerError(f"{context} has invalid nonnegative counter {key}: {value!r}")
    return value


METADATA_RETRY_COUNTERS = (
    "direct_metadata_unstable_read_retries",
    "direct_metadata_unstable_read_recoveries",
    "direct_metadata_unstable_read_exhaustions",
    "direct_metadata_unstable_root_unavailable",
    "direct_metadata_unstable_dentry_decode",
    "direct_metadata_unstable_inode_decode",
    "direct_metadata_unstable_snapshot_changed",
)


METADATA_ADMISSION_COUNTERS = (
    "direct_metadata_membership_waits",
    "direct_metadata_membership_wait_ns",
)

def validate_native_writer_persistence(summary: dict[str, Any]) -> dict[str, Any]:
    totals: Counter[str] = Counter()
    for record in summary["records"]:
        stats = record["stats"]
        values = {key: _nonnegative_integer(stats, key, "native writer") for key in (
            "writer_host_persist_jobs_queued", "writer_host_persist_jobs_completed",
            "writer_host_persist_jobs_failed", "writer_host_receipt_items_submitted",
            "writer_host_msync_persist_jobs", "writer_host_zicbom_persist_jobs",
        )}
        completed = values["writer_host_persist_jobs_completed"]
        if (values["writer_host_persist_jobs_failed"] != 0
                or values["writer_host_zicbom_persist_jobs"] != 0
                or any(values[key] != completed for key in (
                    "writer_host_persist_jobs_queued", "writer_host_receipt_items_submitted",
                    "writer_host_msync_persist_jobs"))):
            raise RunnerError(f"native writer jobs/receipts are not complete: {values}")
        totals.update(values)
    if totals["writer_host_persist_jobs_completed"] <= 0:
        raise RunnerError("native writer produced no persistence receipt")
    return {"accepted": True, "provider": "msync", "volatile_model": True, **totals}


def validate_cxl_serving_records(
    records: list[dict[str, Any]],
    mpi_ranks: int,
    cursor_mode: str,
    cq_wait_mode: str,
    *,
    require_metadata_activity: bool = True,
) -> dict[str, Any]:
    expected_ranks = set(range(mpi_ranks))
    active_ranks: set[int] = set()
    totals: Counter[str] = Counter()
    per_rank: list[dict[str, Any]] = []
    for record in records:
        rank = record.get("mpi_rank")
        if rank not in expected_ranks or record.get("endpoint") != rank:
            raise RunnerError("CXL POSIX summary rank/endpoint identity is inconsistent")
        if record.get("schema_version") != "legofs.posix.path-summary.v4":
            raise RunnerError("native CXL run requires POSIX summary schema v4")
        evidence = record.get("cxl_serving_evidence")
        if not isinstance(evidence, list) or len(evidence) != 1:
            raise RunnerError("native 1S run requires exactly one CXL authority record")
        lane = evidence[0]
        if not isinstance(lane, dict) or lane.get("authority_id") != 0:
            raise RunnerError("CXL serving evidence does not identify authority zero")
        if lane.get("lane_id") != rank or lane.get("lane_role") != "client_fs":
            raise RunnerError("CXL serving evidence does not use the rank CLIENT_FS lane")
        for generation in ("format_generation", "session_generation", "lane_generation"):
            if _nonnegative_integer(lane, generation, "CXL lane") <= 0:
                raise RunnerError(f"CXL lane has a nonpositive {generation}")
        for bootstrap in ("bootstrap_tcp_connections", "bootstrap_tcp_exchanges"):
            if _nonnegative_integer(lane, bootstrap, "CXL lane") != 1:
                raise RunnerError(f"CXL lane {bootstrap} is not exactly one")
        if _nonnegative_integer(lane, "bootstrap_tcp_bytes", "CXL lane") <= 0:
            raise RunnerError("CXL bootstrap byte evidence is missing")
        submitted = _nonnegative_integer(lane, "sqe_submitted", "CXL lane")
        completed = _nonnegative_integer(lane, "cqe_consumed", "CXL lane")
        if submitted <= 0 or completed != submitted:
            raise RunnerError("CXL local SQE/CQE counters are not positive and balanced")
        sequences = lane.get("shared_sequences")
        if not isinstance(sequences, dict) or any(
            _nonnegative_integer(sequences, key, "CXL shared lane") != submitted
            for key in ("sq_produced", "sq_consumed", "cq_produced", "cq_consumed")
        ):
            raise RunnerError("CXL shared SQ/CQ sequences are not balanced")
        authority_timing = lane.get("authority_timing")
        if not isinstance(authority_timing, dict):
            raise RunnerError("CXL authority timing evidence is missing")
        if (
            _nonnegative_integer(authority_timing, "sqe_consumed", "authority timing")
            != submitted
            or _nonnegative_integer(
                authority_timing, "cqe_published", "authority timing"
            )
            != submitted
            or _nonnegative_integer(
                authority_timing, "successful_request_poll_ns", "authority timing"
            )
            <= 0
            or _nonnegative_integer(
                authority_timing, "dispatcher_backend_ns", "authority timing"
            )
            <= 0
        ):
            raise RunnerError("CXL authority timing does not cover every request")
        client_timing = lane.get("client_timing")
        if not isinstance(client_timing, dict):
            raise RunnerError("CXL client timing evidence is missing")
        if (
            _nonnegative_integer(client_timing, "calls", "client timing") != submitted
            or _nonnegative_integer(client_timing, "sq_publish_ns", "client timing") <= 0
            or _nonnegative_integer(client_timing, "cq_wait_ns", "client timing") <= 0
        ):
            raise RunnerError("CXL client timing does not cover every request")
        if lane.get("cursor_mode") != cursor_mode:
            raise RunnerError("CXL cursor mode differs from the requested mode")
        if lane.get("cq_wait_mode") != cq_wait_mode:
            raise RunnerError("CXL CQ wait mode differs from the requested mode")
        if lane.get("direct_metadata_capability") is not True:
            raise RunnerError("direct CXL metadata capability is absent")
        attempts = _nonnegative_integer(lane, "direct_metadata_attempts", "direct metadata")
        hits = _nonnegative_integer(lane, "direct_metadata_hits", "direct metadata")
        not_found = _nonnegative_integer(
            lane, "direct_metadata_not_found_hits", "direct metadata"
        )
        fallbacks = _nonnegative_integer(
            lane, "direct_metadata_fallback_commands", "direct metadata"
        )
        fallback_reasons = lane.get("direct_metadata_fallback_reasons")
        if (
            not isinstance(fallback_reasons, dict)
            or any(
                not isinstance(reason, str)
                or not reason
                or not isinstance(count, int)
                or isinstance(count, bool)
                or count <= 0
                for reason, count in fallback_reasons.items()
            )
            or sum(fallback_reasons.values()) != fallbacks
        ):
            raise RunnerError("direct metadata fallback-reason accounting is inconsistent")
        elided = _nonnegative_integer(
            lane, "direct_metadata_commands_elided", "direct metadata"
        )
        if (
            (require_metadata_activity and (attempts <= 0 or hits + not_found <= 0))
            or fallbacks != 0
            or attempts != hits + not_found + fallbacks
            or elided != hits + not_found
        ):
            raise RunnerError(
                "direct CXL metadata accounting is not complete and fallback-free: "
                f"reasons={fallback_reasons}"
            )
        retry_counts = {key: _nonnegative_integer(lane, key, "direct metadata")
                        for key in METADATA_RETRY_COUNTERS + METADATA_ADMISSION_COUNTERS}
        if retry_counts["direct_metadata_unstable_read_exhaustions"] != 0:
            raise RunnerError("direct metadata exhausted its stable-read bound")
        write_delta = {
            key: _nonnegative_integer(lane, key, "direct PGAS write")
            for key in (
                "direct_write_delta_eligibility_checks",
                "direct_write_delta_eligible_windows",
                "direct_write_delta_eligible_records",
                "direct_write_delta_publications",
                "direct_write_ring_publications",
                "direct_write_apply_waits",
                "direct_write_apply_wait_yields",
                "direct_write_apply_wait_ns",
                "direct_write_proof_required",
                "direct_write_proof_not_required",
                "direct_write_proofs_published",
                "direct_write_ring_proofs_published",
            )
        }
        ring_state = lane.get("direct_write_ring_state")
        if (
            not isinstance(ring_state, dict)
            or any(
                not isinstance(ring_state.get(key), int)
                or isinstance(ring_state.get(key), bool)
                or ring_state[key] < 0
                for key in (
                    "visible",
                    "proof",
                    "applied",
                    "durable",
                    "reclaim",
                    "failed_sequence",
                )
            )
            or ring_state["failed_sequence"] != 0
            or ring_state["proof"] > ring_state["visible"]
            or ring_state["visible"] != ring_state["applied"]
            or ring_state["applied"] != ring_state["durable"]
            or ring_state["durable"] != ring_state["reclaim"]
        ):
            raise RunnerError("direct PGAS write ring did not reach a clean V/A/D/reclaim cut")
        if (
            write_delta["direct_write_delta_eligibility_checks"]
            < write_delta["direct_write_delta_eligible_windows"]
            or write_delta["direct_write_delta_eligible_windows"] <= 0
            or write_delta["direct_write_delta_eligible_records"] <= 0
            or write_delta["direct_write_delta_eligible_records"]
            != write_delta["direct_write_delta_publications"]
            or write_delta["direct_write_ring_publications"] <= 0
            or write_delta["direct_write_ring_publications"]
            > write_delta["direct_write_delta_publications"]
            or write_delta["direct_write_proof_required"]
            + write_delta["direct_write_proof_not_required"]
            != write_delta["direct_write_delta_publications"]
            or write_delta["direct_write_proofs_published"]
            != write_delta["direct_write_proof_required"]
            or write_delta["direct_write_ring_proofs_published"]
            > write_delta["direct_write_proofs_published"]
            or write_delta["direct_write_ring_proofs_published"]
            > write_delta["direct_write_ring_publications"]
        ):
            raise RunnerError(
                "direct PGAS write publication/proof accounting is inconsistent"
            )
        for key in FORBIDDEN_CXL_COUNTERS:
            if _nonnegative_integer(lane, key, "CXL lane") != 0:
                raise RunnerError(f"nonzero forbidden post-ready CXL counter: {key}")
        region_mmap_calls = _nonnegative_integer(
            record["stats"], "direct_read_region_mmap_calls", "POSIX summary"
        )
        dynamic_mmap_calls = _nonnegative_integer(
            record["stats"], "direct_read_dynamic_mmap_calls", "POSIX summary"
        )
        if region_mmap_calls != 1 or dynamic_mmap_calls != 0:
            raise RunnerError(
                "native CXL direct reads did not use exactly one premapped region"
            )
        active = sum(
            _nonnegative_integer(record["stats"], key, "POSIX summary")
            for key in ("open_ops", "read_ops", "write_ops")
        )
        if active <= 0:
            continue
        active_ranks.add(rank)
        row = {
            "mpi_rank": rank,
            "endpoint": rank,
            "sqe_submitted": submitted,
            "cqe_consumed": completed,
            "bootstrap_tcp_connections": 1,
            "bootstrap_tcp_exchanges": 1,
            **retry_counts,
            "direct_metadata_fallback_commands": fallbacks,
            "direct_metadata_attempts": attempts,
            "direct_metadata_hits": hits,
            "direct_metadata_not_found_hits": not_found,
            "direct_metadata_commands_elided": elided,
            **write_delta,
            "direct_read_region_mmap_calls": region_mmap_calls,
            "direct_read_dynamic_mmap_calls": dynamic_mmap_calls,
            "forbidden_post_ready": {key: lane[key] for key in FORBIDDEN_CXL_COUNTERS},
        }
        per_rank.append(row)
        for key, value in row.items():
            if key not in ("mpi_rank", "endpoint", "forbidden_post_ready"):
                totals[key] += value
    if active_ranks != expected_ranks or len(per_rank) != mpi_ranks:
        raise RunnerError("active CXL evidence does not cover exactly one record per MPI rank")
    per_rank.sort(key=lambda row: row["mpi_rank"])
    return {
        "accepted": True,
        "transport": "cxl",
        "cursor_mode": cursor_mode,
        "cq_wait_mode": cq_wait_mode,
        **dict(totals),
        "per_rank": per_rank,
    }


def validate_extended_posix_coverage(
    summary: dict[str, Any], mpi_ranks: int = 2
) -> dict[str, int]:
    if counter_value(summary["aggregate"], "realpath_ops") < 3 * mpi_ranks:
        raise RunnerError("extended IO500 did not exercise realpath for all find phases/ranks")
    handled_by_name = {
        row["name"]: row["handled"]
        for row in summary["syscalls"]
        if isinstance(row.get("name"), str) and isinstance(row.get("handled"), int)
    }
    required = (
        "read",
        "write",
        "close",
        "fstat",
        "lseek",
        "access",
        "fsync",
        "mkdir",
        "rmdir",
        "unlink",
        "statfs",
        "sync",
        "getdents64",
        "openat",
        "newfstatat",
    )
    missing = [name for name in required if handled_by_name.get(name, 0) <= 0]
    if missing:
        raise RunnerError(f"extended IO500 missed required POSIX calls: {missing}")
    return {name: handled_by_name[name] for name in required}


def validate_system_sync_bridge(
    io500_text: str, summary: dict[str, Any], mpi_ranks: int
) -> dict[str, int | bool]:
    expected = 2 * mpi_ranks
    handled_sync = sum(
        row.get("handled", 0)
        for row in summary["syscalls"]
        if row.get("name") == "sync"
    )
    bridged = io500_text.count(SYSTEM_SYNC_BRIDGED_TOKEN)
    skipped = io500_text.count(INTERCEPT_EXECUTABLE_SKIPPED_TOKEN)
    if handled_sync != expected or bridged != expected:
        raise RunnerError("IO500 system syncs did not all cross the parent CXL lane")
    if skipped != 2 * expected:
        raise RunnerError("IO500 host-sync children did not obey executable scoping")
    return {
        "accepted": True,
        "handled_cxl_syncs": handled_sync,
        "bridge_markers": bridged,
        "scoped_child_initializations": skipped,
    }


def validate_coherent_read_cache(summary: dict[str, Any]) -> dict[str, Any]:
    aggregate = summary["aggregate"]
    hits = counter_value(aggregate, "direct_read_cache_hits")
    misses = counter_value(aggregate, "direct_read_cache_misses")
    cold_bypasses = counter_value(aggregate, "direct_read_cache_cold_bypasses")
    descriptor_loads = counter_value(aggregate, "direct_read_descriptor_loads")
    data_maps = counter_value(aggregate, "direct_read_data_maps")
    region_mmap_calls = counter_value(aggregate, "direct_read_region_mmap_calls")
    dynamic_mmap_calls = counter_value(aggregate, "direct_read_dynamic_mmap_calls")
    acquire_rpcs = counter_value(aggregate, "direct_read_acquire_rpcs")
    release_rpcs = counter_value(aggregate, "direct_read_release_rpcs")
    release_leases = counter_value(aggregate, "direct_read_release_leases")
    snapshot_acquires = counter_value(
        aggregate, "direct_read_snapshot_acquire_rpcs"
    )
    snapshot_entries = counter_value(aggregate, "direct_read_snapshot_entries")
    snapshot_release_rpcs = counter_value(
        aggregate, "direct_read_snapshot_release_rpcs"
    )
    if hits <= 0 or misses <= 0:
        raise RunnerError("coherent direct-read cache produced no hit or no miss")
    if descriptor_loads + cold_bypasses < hits + misses:
        raise RunnerError("publication descriptor loads do not cover cache lookups")
    # A close batch releases one snapshot per item, while the POSIX RPC counter
    # counts the batch once. Direct read-only opens pin an epoch and load their
    # layout without taking a server snapshot/range lease.
    lanes = [lane for record in summary.get("records", [])
             for lane in record.get("cxl_serving_evidence") or []]
    batch_commands = sum(_nonnegative_integer(lane, "batched_close_commands", "CXL close") for lane in lanes)
    batch_items = sum(_nonnegative_integer(lane, "batched_close_items", "CXL close") for lane in lanes)
    if batch_items < batch_commands or batch_commands > snapshot_release_rpcs:
        raise RunnerError("invalid batched snapshot close accounting")
    snapshot_releases = snapshot_release_rpcs + batch_items - batch_commands
    direct_entries = aggregate.get("direct_ro_layout_entries_loaded", 0)
    if aggregate.get("direct_ro_epoch_acquires", 0) != aggregate.get("direct_ro_epoch_releases", 0):
        raise RunnerError("direct read-only epoch lifetime is not balanced")
    if snapshot_releases != snapshot_acquires:
        raise RunnerError("direct-read snapshot lifetime is not balanced")
    range_leases = release_leases - snapshot_releases
    if range_leases < 0 or data_maps > snapshot_entries + range_leases + direct_entries:
        raise RunnerError("direct-read mappings exceed their protected generations")
    if snapshot_acquires == 0 and direct_entries == 0 and data_maps != range_leases:
        raise RunnerError("direct-read range mapping/lease lifecycle is not balanced")
    if release_rpcs <= 0 or release_rpcs > release_leases:
        raise RunnerError("direct-read release batching counters are invalid")
    if acquire_rpcs >= hits + misses:
        raise RunnerError("coherent read cache did not eliminate any acquire RPC")
    return {
        "enabled": True,
        "hits": hits,
        "misses": misses,
        "cold_bypasses": cold_bypasses,
        "invalidations": counter_value(
            aggregate, "direct_read_cache_invalidations"
        ),
        "descriptor_loads": descriptor_loads,
        "data_maps": data_maps,
        "region_mmap_calls": region_mmap_calls,
        "dynamic_mmap_calls": dynamic_mmap_calls,
        "acquire_rpcs": acquire_rpcs,
        "release_rpcs": release_rpcs,
        "release_leases": release_leases,
        "snapshot_acquires": snapshot_acquires,
        "snapshot_entries": snapshot_entries,
        "snapshot_release_rpcs": snapshot_release_rpcs,
        "snapshot_releases": snapshot_releases,
        "direct_ro_layout_entries": direct_entries,
        "batched_close_commands": batch_commands,
        "batched_close_items": batch_items,
        "release_batch_ratio": release_leases / release_rpcs,
        "hit_ratio": hits / (hits + misses),
        "rpc_elimination_ratio": 1.0 - acquire_rpcs / (hits + misses),
    }


LIFECYCLE_RPC_TIMERS = (
    ("metadata_lookup", "lifecycle_metadata_lookup", "metadata"),
    ("metadata_update", "lifecycle_metadata_update", "metadata"),
    ("metadata_readback", "lifecycle_metadata_readback", "metadata"),
    ("file_info", "lifecycle_file_info", "metadata"),
    ("operation_id_grant", "lifecycle_operation_id_grant", "metadata"),
    ("blob_read", "lifecycle_blob_read", "data"),
    ("blob_write", "lifecycle_blob_write", "data"),
    ("direct_write_prepare", "lifecycle_direct_write_prepare", "data"),
    ("direct_write_finish", "lifecycle_direct_write_finish", "data"),
    ("write_arena_acquire", "lifecycle_write_arena_acquire", "data"),
    ("write_arena_commit", "lifecycle_write_arena_commit", "data"),
    ("write_arena_release", "lifecycle_write_arena_release", "data"),
    ("direct_read_acquire", "direct_read_acquire", "data"),
    ("direct_read_release", "direct_read_release", "data"),
)


def summarize_lifecycle_rpc_costs(stats: dict[str, Any]) -> dict[str, Any]:
    rows = []
    category_totals: dict[str, dict[str, int]] = {
        "metadata": {"ops": 0, "wait_ns": 0},
        "data": {"ops": 0, "wait_ns": 0},
    }
    for name, prefix, category in LIFECYCLE_RPC_TIMERS:
        ops = counter_value(stats, f"{prefix}_rpcs")
        wait_ns = counter_value(stats, f"{prefix}_ns")
        if ops == 0 and wait_ns != 0:
            raise RunnerError(f"RPC timer {name} has wait time without an operation")
        category_totals[category]["ops"] += ops
        category_totals[category]["wait_ns"] += wait_ns
        rows.append(
            {
                "name": name,
                "category": category,
                "ops": ops,
                "wait_ns": wait_ns,
                "wait_ms": wait_ns / 1_000_000,
                "mean_us": wait_ns / ops / 1_000 if ops else 0.0,
            }
        )
    total_ops = sum(entry["ops"] for entry in category_totals.values())
    total_wait_ns = sum(entry["wait_ns"] for entry in category_totals.values())
    for row in rows:
        row["wait_share"] = row["wait_ns"] / total_wait_ns if total_wait_ns else 0.0
    rows.sort(key=lambda row: (-row["wait_ns"], row["name"]))
    categories = {
        category: {
            **values,
            "wait_ms": values["wait_ns"] / 1_000_000,
            "wait_share": values["wait_ns"] / total_wait_ns if total_wait_ns else 0.0,
        }
        for category, values in category_totals.items()
    }
    return {
        "ops": total_ops,
        "wait_ns": total_wait_ns,
        "wait_ms": total_wait_ns / 1_000_000,
        "categories": categories,
        "rows": rows,
    }


def analyze_lifecycle_rpc_costs(summary: dict[str, Any]) -> dict[str, Any]:
    return {
        "clock": "client monotonic elapsed around RPC await",
        "aggregation": "sum across intercepted threads; not workload wall time",
        "aggregate": summarize_lifecycle_rpc_costs(summary["aggregate"]),
        "ranks": [
            {
                "mpi_rank": rank["mpi_rank"],
                **summarize_lifecycle_rpc_costs(rank["stats"]),
            }
            for rank in summary["rank_aggregates"]
        ],
    }


def validate_uncached_direct_read(summary: dict[str, Any]) -> dict[str, Any]:
    aggregate = summary["aggregate"]
    hits = counter_value(aggregate, "direct_read_cache_hits")
    misses = counter_value(aggregate, "direct_read_cache_misses")
    cold_bypasses = counter_value(aggregate, "direct_read_cache_cold_bypasses")
    invalidations = counter_value(aggregate, "direct_read_cache_invalidations")
    descriptor_loads = counter_value(aggregate, "direct_read_descriptor_loads")
    data_maps = counter_value(aggregate, "direct_read_data_maps")
    region_mmap_calls = counter_value(aggregate, "direct_read_region_mmap_calls")
    dynamic_mmap_calls = counter_value(aggregate, "direct_read_dynamic_mmap_calls")
    acquire_rpcs = counter_value(aggregate, "direct_read_acquire_rpcs")
    release_rpcs = counter_value(aggregate, "direct_read_release_rpcs")
    release_leases = counter_value(aggregate, "direct_read_release_leases")
    if any((hits, misses, cold_bypasses, invalidations, descriptor_loads)):
        raise RunnerError("uncached control unexpectedly used coherent read-cache state")
    if (
        acquire_rpcs <= 0
        or data_maps != acquire_rpcs
        or release_rpcs != acquire_rpcs
        or release_leases != acquire_rpcs
    ):
        raise RunnerError("uncached direct-read mapping/lease lifecycle is not balanced")
    return {
        "enabled": False,
        "hits": hits,
        "misses": misses,
        "cold_bypasses": cold_bypasses,
        "invalidations": invalidations,
        "descriptor_loads": descriptor_loads,
        "data_maps": data_maps,
        "region_mmap_calls": region_mmap_calls,
        "dynamic_mmap_calls": dynamic_mmap_calls,
        "acquire_rpcs": acquire_rpcs,
        "release_rpcs": release_rpcs,
        "release_leases": release_leases,
        "hit_ratio": 0.0,
        "rpc_elimination_ratio": 0.0,
    }


def parse_io500_result(path: Path, mpi_ranks: int = 2) -> dict[str, Any]:
    text = path.read_text(encoding="utf-8", errors="replace")
    sections = re.findall(r"^\[([^]]+)\]\s*$", text, flags=re.MULTILINE)
    missing = [task for task in EXPECTED_TASKS if task not in sections]
    if missing:
        raise RunnerError(f"IO500 result lacks required tasks: {missing}")
    procs = re.search(r"^procs\s*=\s*(\d+)\s*$", text, flags=re.MULTILINE)
    if procs is None or int(procs.group(1)) != mpi_ranks:
        raise RunnerError(
            f"IO500 result does not report exactly {mpi_ranks} MPI ranks"
        )
    score = re.search(r"^SCORE\s*=\s*(.+)$", text, flags=re.MULTILINE)
    if score is None:
        raise RunnerError("IO500 result lacks the aggregate score record")
    find = {}
    for task in FIND_TASKS:
        block_match = re.search(
            rf"(?ms)^\[{re.escape(task)}\]\s*$\n(.*?)(?=^\[[^]]+\]\s*$|\Z)",
            text,
        )
        block = block_match.group(1) if block_match else ""
        found_match = re.search(r"^found\s*=\s*(\d+)\s*$", block, flags=re.MULTILINE)
        find[task] = {
            "found": int(found_match.group(1)) if found_match else None,
            "invalid": "INVALID" in block,
        }
    return {
        "sections": sections,
        "expected_tasks": list(EXPECTED_TASKS),
        "mpi_ranks": mpi_ranks,
        "score_record": score.group(1).strip(),
        "no_invalid": "INVALID" not in text,
        "find": find,
    }


def validate_find_coverage(result: dict[str, Any], profile: str) -> None:
    if profile not in (
        "find-valid",
        "capacity-safe-extended-20s",
        "official-extended-300s",
    ):
        return
    missing = [
        task
        for task in FIND_TASKS
        if result["find"][task]["found"] is None
        or result["find"][task]["found"] <= 0
        or result["find"][task]["invalid"]
    ]
    if missing:
        raise RunnerError(f"{profile} profile did not produce valid find matches: {missing}")


def validate_authority_idle_policy(text: str, expected: str) -> dict[str, Any]:
    policies = re.findall(r"LEGOFS_CXL_EXECUTION_POLICY [^\n]*idle_wait_mode=(\w+)", text)
    if policies != [expected]:
        raise RunnerError(f"authority idle policy mismatch: {policies}, expected {expected}")
    snapshots = []
    for match in re.finditer(
        r"LEGOFS_CXL_AUTHORITY_IDLE mode=(\w+) cumulative=true waits=(\d+) "
        r"wait_ns=(\d+) elapsed_ns=(\d+) sqe_polled=(\d+) completed=(\d+)", text
    ):
        if match[1] != expected:
            raise RunnerError("authority idle snapshot has wrong policy")
        row = dict(zip(("waits", "wait_ns", "elapsed_ns", "sqe_polled", "completed"),
                       map(int, match.groups()[1:])))
        if row["wait_ns"] > row["elapsed_ns"] or (snapshots and any(
            row[key] < snapshots[-1][key] for key in row
        )):
            raise RunnerError("authority idle counters are inconsistent")
        snapshots.append(row)
    return {"mode": expected, "snapshots": snapshots,
            "scope": "cumulative process time; final partial interval omitted; not exclusive CPU time"}


def validate_find_accesses(directory: Path, mpi_ranks: int) -> dict[str, Any]:
    """A diagnostic stonewall never excuses pfind's per-rank access errors."""
    evidence = {}
    for task in FIND_TASKS:
        path = directory / f"{task}.csv"
        try:
            with path.open(encoding="utf-8", newline="") as stream:
                if not stream.readline().startswith("runtime:"):
                    raise ValueError("missing runtime header")
                rows = list(csv.DictReader(stream, skipinitialspace=True))
            ranks = []
            for row in rows:
                counts = {key: int(row[key]) for key in
                          ("rank", "errors", "unknown", "found", "total", "checked")}
                if min(counts.values()) < 0 or counts["errors"] != 0:
                    raise ValueError(f"access counts {counts}")
                ranks.append(counts)
            if sorted(row["rank"] for row in ranks) != list(range(mpi_ranks)):
                raise ValueError("missing or duplicate MPI rank")
        except (OSError, ValueError, KeyError, TypeError, csv.Error) as error:
            raise RunnerError(f"{task} failed pfind access validation: {error}") from error
        evidence[task] = {"ranks": ranks, "errors": 0}
    return evidence


def verifier_axes(result: dict[str, Any], verifier: dict[str, Any]) -> dict[str, bool]:
    combined = verifier["stdout"] + "\n" + verifier["stderr"]
    invalid_ok = "[OK] But this is an invalid run!" in combined
    verify_clean = verifier["rc"] == 0 and "[OK]" in combined and result["no_invalid"]
    verify_hash_ok = (verifier["rc"] == 0 and "[OK]" in combined) or invalid_ok
    return {
        "no_invalid": bool(result["no_invalid"]),
        "verify_clean": verify_clean,
        "verify_hash_ok": verify_hash_ok,
        "expected_invalid_diagnosis": verifier["rc"] == 1 and invalid_ok,
    }


def validate_workload_axes(
    io500_rc: int,
    result: dict[str, Any],
    verifier: dict[str, Any],
    mpi_ranks: int = 2,
    profile: str = "quick",
) -> dict[str, Any]:
    axes = verifier_axes(result, verifier)
    if io500_rc != 0:
        raise RunnerError(f"IO500 exited with rc={io500_rc}")
    official = profile == "official-extended-300s"
    if official:
        if not axes["no_invalid"] or not axes["verify_clean"]:
            raise RunnerError("official IO500 profile was not verifier-clean")
        if not axes["verify_hash_ok"] or axes["expected_invalid_diagnosis"]:
            raise RunnerError("official IO500 package has an invalid verifier outcome")
    else:
        if axes["no_invalid"]:
            raise RunnerError("fixed semantic workload unexpectedly omitted INVALID")
        if axes["verify_clean"]:
            raise RunnerError("fixed semantic workload must not be reported as verifier-clean")
        if not axes["verify_hash_ok"] or not axes["expected_invalid_diagnosis"]:
            raise RunnerError("corrected verifier did not confirm the expected invalid package")
    return {
        "program_path": True,
        **axes,
        "rank_scope": {"mpi_ranks": mpi_ranks, "physical_hosts": 1},
        "official_profile": official,
        "fair_comparison": official,
        "correctness_proof": False,
    }


def workload_rank_environment(
    environment: dict[str, str], intercept: Path, executable: Path
) -> list[str]:
    rank_values = {
        key: value
        for key, value in environment.items()
        if key.startswith("LEGOFS_")
        or key.startswith("INTERCEPT_")
        or key in ("LD_LIBRARY_PATH", "RUST_LOG")
    }
    rank_values["LD_PRELOAD"] = str(intercept)
    rank_values["LEGOFS_INTERCEPT_EXECUTABLE"] = str(executable.resolve())
    return [f"{key}={value}" for key, value in sorted(rank_values.items())]


def mpi_runtime_environment() -> dict[str, str]:
    environment = clean_subprocess_env()
    environment.update(
        {
            "OMPI_MCA_pml": "ob1",
            "OMPI_MCA_btl": "self,tcp,vader",
            "OMPI_MCA_mtl": "^ofi",
            "PMIX_MCA_gds": "hash",
            "PMIX_MCA_psec": "native",
            "HWLOC_COMPONENTS": "-opencl",
        }
    )
    return environment



class NativePhaseWatchdog:
    pattern = re.compile(r"\b(" + "|".join(map(re.escape, EXPECTED_TASKS))
                         + r")\s+\S+\s+(?:GiB/s|kIOPS)\s*:\s*time\s+([0-9.]+)\s+seconds")

    def __init__(self, limit=600):
        self.limit = limit
        self.partial = ""
        self.window = None
        self.completed = set()
        self.last_phase = "before-first-result"

    def observe(self, text, now):
        lines = (self.partial + text).split("\n")
        self.partial = lines.pop()
        for line in lines:
            if "IO500 version " in line and self.window is None:
                self.window = now
            match = self.pattern.search(line)
            if match is None:
                continue
            phase, seconds = match.group(1), float(match.group(2))
            if seconds > self.limit:
                raise RunnerError(f"IO500 phase {phase} exceeded {self.limit}s: {seconds}s")
            if phase not in self.completed:
                self.completed.add(phase)
                self.last_phase = phase
                self.window = now
        if self.window is not None and now - self.window > self.limit:
            raise RunnerError(f"IO500 made no phase progress for {self.limit}s after {self.last_phase}")


def mpi_session_members(session_id, birth_ticks):
    try:
        leader = Path(f"/proc/{session_id}/stat").read_text().split(") ", 1)[1].split()
    except (FileNotFoundError, ProcessLookupError):
        leader = None
    if leader is not None and int(leader[19]) != birth_ticks:
        raise RunnerError("MPI session leader PID was reused; refusing cleanup")
    members = []
    for proc in Path("/proc").iterdir():
        if not proc.name.isdigit():
            continue
        try:
            fields = (proc / "stat").read_text().split(") ", 1)[1].split()
        except (FileNotFoundError, ProcessLookupError):
            continue
        if int(fields[3]) == session_id and int(fields[19]) >= birth_ticks and fields[0] != "Z":
            members.append({"pid": int(proc.name), "start_ticks": int(fields[19])})
    return members


def stop_mpi_session(process, birth_ticks, grace=5):
    # A dedicated session belongs to this Popen launch, including children left
    # behind when the launcher exits. pidfds protect against PID reuse.
    for sig in (signal.SIGTERM, signal.SIGKILL):
        for member in mpi_session_members(process.pid, birth_ticks):
            try:
                fd = os.pidfd_open(member["pid"])
                try:
                    fields = Path(f"/proc/{member['pid']}/stat").read_text().split(") ", 1)[1].split()
                    if int(fields[3]) != process.pid or int(fields[19]) != member["start_ticks"]:
                        raise RunnerError("MPI process identity changed during cleanup")
                    signal.pidfd_send_signal(fd, sig)
                finally:
                    os.close(fd)
            except (FileNotFoundError, ProcessLookupError):
                pass
        deadline = time.monotonic() + grace
        while time.monotonic() < deadline:
            process.poll()
            if not mpi_session_members(process.pid, birth_ticks):
                return {"absent": True, "remaining": [], "session_id": process.pid}
            time.sleep(0.05)
    return {"absent": False, "remaining": mpi_session_members(process.pid, birth_ticks),
            "session_id": process.pid}


def wait_io500(process, log, timeout):
    started = time.monotonic()
    watcher = NativePhaseWatchdog()
    with log.open("r", encoding="utf-8", errors="replace") as stream:
        while True:
            try:
                rc = process.wait(timeout=1)
            except subprocess.TimeoutExpired:
                rc = None
            now = time.monotonic()
            watcher.observe(stream.read(), now)
            if rc is not None:
                return rc
            if now - started > timeout:
                raise RunnerError(f"IO500 timed out after {timeout}s")


def run_io500(
    args: argparse.Namespace,
    paths: RuntimePaths,
    environment: dict[str, str],
    *,
    config: Path,
    workdir: Path,
    log: Path,
    application_command: list[str] | None = None,
) -> tuple[int, list[str]]:
    program = (
        [str(paths.io500), str(config), "--mode=extended"]
        if application_command is None else list(application_command)
    )
    if not program or not program[0]:
        raise RunnerError("workload application command is empty")
    rank_environment = workload_rank_environment(
        environment, paths.intercept, Path(program[0])
    )
    command = [
        str(paths.mpirun),
        "--oversubscribe",
        "--bind-to",
        "none",
        "--wdir",
        str(workdir),
        "-np",
        str(args.mpi_ranks),
    ]
    if os.geteuid() == 0:
        command.append("--allow-run-as-root")
    application = [
        str(paths.env),
        *rank_environment,
        *program,
    ]
    if getattr(args, "serving_transport", "legacy") == "cxl":
        if paths.rank_launcher is None or paths.numactl is None:
            raise RunnerError("native CXL MPI launcher paths are unavailable")
        command.extend(
            [
                sys.executable,
                str(paths.rank_launcher),
                "--client-cpus",
                args.client_cpus,
                "--memory-node",
                str(args.memory_node),
                "--endpoint-base",
                "0",
                "--numactl",
                str(paths.numactl),
                "--placement-dir",
                str(log.parent / "client-placement"),
                "--",
                *application,
            ]
        )
    else:
        command.extend([*numa_prefix(args, paths), *application])
    mpi_environment = mpi_runtime_environment()
    with log.open("wb", buffering=0) as output:
        process = subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=output,
            stderr=subprocess.STDOUT,
            env=mpi_environment,
            start_new_session=True,
        )
        birth_ticks = int(Path(f"/proc/{process.pid}/stat").read_text().split(") ", 1)[1].split()[19])
        cleanup_path = log.parent / "io500-process-cleanup.json"
        write_json(log.parent / "io500-process-identity.json", {
            "pid": process.pid, "start_ticks": birth_ticks, "command": command,
        })
        write_json(cleanup_path, {"absent": False, "session_id": process.pid})
        try:
            rc = wait_io500(process, log, args.timeout)
        except KeyboardInterrupt as error:
            raise RunnerError("IO500 interrupted") from error
        finally:
            cleanup_record = stop_mpi_session(process, birth_ticks)
            write_json(cleanup_path, cleanup_record)
            if not cleanup_record["absent"]:
                raise RunnerError(f"MPI session remains after cleanup: {cleanup_record}")
    return rc, command


def load_client_placement_records(
    directory: Path, mpi_ranks: int
) -> list[dict[str, Any]]:
    files = sorted(directory.glob("rank-*.json"))
    if len(files) != mpi_ranks:
        raise RunnerError(
            f"expected {mpi_ranks} client placement records, found {len(files)}"
        )
    records = [read_json(path) for path in files]
    if any(record.get("schema_version") != "legofs.giga-rank-placement.v1" for record in records):
        raise RunnerError("client placement record has an unexpected schema")
    return records


def run_placement(
    paths: RuntimePaths,
    pool: Path,
    expected_node: int,
    output: Path,
    min_data_pages: int,
    pool_offset: int = 0,
    pool_length: int | None = None,
) -> dict[str, Any]:
    assert paths.placement_verifier is not None
    command = [
        sys.executable,
        str(paths.placement_verifier),
        "--pool",
        str(pool),
        "--expected-node",
        str(expected_node),
        "--min-data-pages",
        str(max(1, min_data_pages)),
        "--pool-offset",
        str(pool_offset),
        "--output",
        str(output),
    ]
    if pool_length is not None:
        command.extend(["--pool-length", str(pool_length)])
    if pool_offset:
        command.append("--whole-region")
    result = command_result(command, timeout=300)
    output_created = output.is_file()
    write_json(
        output.with_name(f"{output.stem}-command.json"),
        {
            "command": command,
            "rc": result["rc"],
            "stdout": result["stdout"],
            "stderr": result["stderr"],
            "output": str(output),
            "output_created": output_created,
        },
    )
    record = read_json(output) if output_created else None
    return {**result, "record": record}


def placement_rejection_detail(result: dict[str, Any]) -> str:
    record = result.get("record")
    if isinstance(record, dict):
        return (
            f"rc={result.get('rc')} nodes={record.get('nodes')} "
            f"errors={record.get('query_errors')} "
            f"resident={record.get('data_resident_pages')}/"
            f"{record.get('minimum_data_pages')}"
        )
    stderr = str(result.get("stderr", "")).strip().splitlines()
    reason = stderr[-1] if stderr else "verifier produced no JSON record"
    return f"rc={result.get('rc')} {reason}"


def placement_minimum_data_pages(snapshot: dict[str, int]) -> int:
    allocated_pages = counter_value(snapshot, "allocated_pages")
    live_extents = counter_value(snapshot, "live_extents")
    if live_extents == 0 or live_extents > allocated_pages:
        raise RunnerError("pool placement witness has invalid live-extent coverage")
    # mincore intentionally reports only pages that are currently resident.
    # Allocator-reserved pages may be sparse or swapped and therefore have no
    # queryable NUMA node. Requiring one resident data page per live extent is
    # the established non-degenerate witness; every reported page must still
    # be on the expected node, with the wrong-node run serving as a control.
    return live_extents


def copy_server_state(data_dir: Path, destination: Path, pool: Path) -> None:
    destination.mkdir()
    for source in sorted(data_dir.rglob("*")):
        if source == pool or source.is_dir():
            continue
        if source.is_symlink():
            raise RunnerError(f"unexpected symlink in server state: {source}")
        if source.stat().st_size > MAX_SERVER_STATE_ARTIFACT_BYTES:
            raise RunnerError(f"unexpectedly large server state file: {source}")
        target = destination / source.relative_to(data_dir)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)


def cleanup_owned_run(run_root: Path, token: str) -> dict[str, Any]:
    marker = run_root / ".legofs-lifecycle-io500-owned.json"
    record = read_json(marker)
    if (
        record.get("schema_version") != OWNERSHIP_SCHEMA
        or record.get("token") != token
        or record.get("run_root") != str(run_root)
    ):
        raise RunnerError("run ownership marker does not authorize cleanup")
    if not run_root.is_dir() or run_root.is_symlink():
        raise RunnerError("owned run root is not a real directory")
    shutil.rmtree(run_root)
    return {"run_root": str(run_root), "absent": not run_root.exists()}


def run_workload(args: argparse.Namespace, paths: RuntimePaths, preflight_record: dict[str, Any]) -> dict[str, Any]:
    pool_geometry = configured_pool_geometry(args)
    token = uuid.uuid4().hex
    paths.bundle.mkdir(parents=True)
    paths.run_root.mkdir(mode=0o700)
    marker_record = {
        "schema_version": OWNERSHIP_SCHEMA,
        "token": token,
        "run_root": str(paths.run_root),
        "bundle": str(paths.bundle),
    }
    write_json(paths.run_root / ".legofs-lifecycle-io500-owned.json", marker_record)
    write_json(paths.bundle / "ownership.json", marker_record)
    write_json(paths.bundle / "preflight.json", preflight_record)
    if preflight_record.get("build_manifest") is not None:
        write_json(paths.bundle / "build-manifest.json", preflight_record["build_manifest"])
        shutil.copy2(Path(args.build_manifest).with_name("source-files.sha256"), paths.bundle / "source-files.sha256")

    server_dirs = (
        [paths.run_root / "server"]
        if args.server_count == 1
        else [paths.run_root / f"server-{server}" for server in range(args.server_count)]
    )
    base_path = paths.run_root / "namespace"
    client_work = paths.run_root / "client-work"
    results = paths.bundle / "io500-results"
    posix_dir = paths.bundle / "posix-path-summaries"
    client_placement_dir = paths.bundle / "client-placement"
    for directory in (
        *server_dirs,
        base_path / "io500",
        client_work,
        results,
        posix_dir,
        client_placement_dir,
    ):
        directory.mkdir(parents=True)
    if getattr(args, "serving_transport", "legacy") == "cxl":
        pools = [paths.run_root / "cxl-region"]
        shared_region = provision_shared_region(
            pools[0], args.region_size_gib * GIB
        )
        write_json(paths.bundle / "shared-region.json", shared_region)
    else:
        pools = [server_dir / "lifecycle.pool" for server_dir in server_dirs]
    traces = (
        [paths.bundle / "lifecycle-trace.jsonl"]
        if args.server_count == 1
        else [
            paths.bundle / f"lifecycle-trace-server-{server}.jsonl"
            for server in range(args.server_count)
        ]
    )
    config_copy = paths.bundle / "config-source.ini"
    config_effective = paths.bundle / "config-effective.ini"
    shutil.copy2(paths.config_source, config_copy)
    render_effective_config(
        paths.config_source,
        config_effective,
        base_path / "io500",
        results,
        args.mpi_ranks,
    )
    before_host = host_snapshot(paths.run_root.parent, paths.allowed_root)
    before_ras = ras_snapshot()
    write_json(paths.bundle / "host-before.json", before_host)
    write_json(paths.bundle / "ras-before.json", before_ras)

    server_envs = [
        server_environment(
            args,
            paths,
            data_dir=server_dirs[server],
            pool=pools[server],
            trace=traces[server],
            port=args.server_port + server,
        )
        for server in range(args.server_count)
    ]
    client_env = client_environment(
        args,
        paths,
        base_path=base_path,
        pools=pools,
        posix_trace_dir=posix_dir,
    )
    write_json(
        paths.bundle / "environment.json",
        {
            "servers": [
                {key: environment[key] for key in sorted(environment) if key.startswith("LEGOFS_")}
                for environment in server_envs
            ],
            "client": {key: client_env[key] for key in sorted(client_env) if key.startswith("LEGOFS_")},
            "region_ids": ["derived-from-local-pool-identity"] * args.server_count,
        },
    )

    server_logs = (
        [paths.bundle / "server.log"]
        if args.server_count == 1
        else [
            paths.bundle / f"server-{server}.log" for server in range(args.server_count)
        ]
    )
    io500_log = paths.bundle / "io500.log"
    server_processes: list[subprocess.Popen[Any]] = []
    pool_offsets = [0 for _ in pools]
    pool_lengths = [pool_geometry.file_bytes for _ in pools]
    cxl_layout: dict[str, int] | None = None
    cpu_llc_placement: dict[str, Any] | None = None
    server_cpu_record: dict[str, Any] | None = None
    cleanup: dict[str, Any] | None = None
    result: dict[str, Any] | None = None
    failure: Exception | None = None
    try:
        native_cxl = getattr(args, "serving_transport", "legacy") == "cxl"
        server_cpus = requested_server_cpus(args) if native_cxl else ()
        server_prefix = (
            physical_cpu_set_prefix(args, paths, server_cpus)
            if native_cxl
            else numa_prefix(args, paths)
        )
        server_command = [
            *server_prefix,
            str(paths.server),
        ]
        for server, (server_log, server_env) in enumerate(zip(server_logs, server_envs)):
            with server_log.open("wb", buffering=0) as output:
                server_processes.append(
                    subprocess.Popen(
                        server_command,
                        stdin=subprocess.DEVNULL,
                        stdout=output,
                        stderr=subprocess.STDOUT,
                        env=server_env,
                        start_new_session=True,
                    )
                )
            if getattr(args, "serving_transport", "legacy") == "cxl":
                cxl_layout = wait_for_cxl_server_layout(
                    server_processes[-1],
                    server_log,
                    args.region_size_gib * GIB,
                )
                pool_offsets[server] = cxl_layout["data_pool_offset"]
                pool_lengths[server] = cxl_layout["data_pool_length"]
                pool_geometry = partition_pool_geometry(
                    pool_lengths[server], args.pool_max_extents,
                    small_segment_count=pool_geometry.small_segment_count,
                )
            else:
                wait_for_server(server_processes[-1], args.server_port + server)
        if getattr(args, "serving_transport", "legacy") == "cxl":
            server_cpu_record = process_cpu_placement(
                server_processes[0].pid,
                "server0",
                args.server_cpu,
                server_cpus,
            )
            write_json(paths.bundle / "server-cpu-llc.json", server_cpu_record)
        write_json(
            paths.bundle
            / ("server-command.json" if args.server_count == 1 else "server-commands.json"),
            (
                {"command": server_command, "pid": server_processes[0].pid}
                if args.server_count == 1
                else [
                    {
                        "server": server,
                        "port": args.server_port + server,
                        "command": server_command,
                        "pid": process.pid,
                    }
                    for server, process in enumerate(server_processes)
                ]
            ),
        )

        fresh = run_inspector(
            args,
            paths,
            diagnostic_client_environment(args, client_env, 0),
            paths.bundle / "inspection-before.log",
        )
        validate_fresh_inspection(fresh)
        directory_smoke = run_directory_smoke(
            args,
            paths,
            diagnostic_client_environment(args, client_env, 1),
            base_path,
            paths.bundle / "posix-directory-smoke.log",
        )
        pool_before_snapshots = [
            pool_snapshot(
                pool,
                pool_geometry,
                pool_offset=pool_offsets[server],
                pool_length=pool_lengths[server],
            )
            for server, pool in enumerate(pools)
        ]
        pool_before = aggregate_pool_snapshots(pool_before_snapshots)
        if pool_before["allocated_pages"] != 0 or pool_before["live_extents"] != 0:
            raise RunnerError("fresh lifecycle pool is already allocated")

        io500_rc, io500_command = run_io500(
            args,
            paths,
            client_env,
            config=config_effective,
            workdir=client_work,
            log=io500_log,
        )
        write_json(paths.bundle / "io500-command.json", {"command": io500_command, "rc": io500_rc})
        if io500_rc != 0:
            raise RunnerError(f"IO500 exited with rc={io500_rc}; see io500.log and server.log")
        failed_servers = [
            {"server": server, "rc": process.returncode}
            for server, process in enumerate(server_processes)
            if process.poll() is not None
        ]
        if failed_servers:
            raise RunnerError(f"LegoFS servers exited during IO500: {failed_servers}")
        if getattr(args, "serving_transport", "legacy") == "cxl":
            assert server_cpu_record is not None
            client_cpu_records = load_client_placement_records(
                client_placement_dir, args.mpi_ranks
            )
            cpu_llc_placement = validate_cpu_llc_placement(
                args, server_cpu_record, client_cpu_records
            )
            write_json(paths.bundle / "cpu-llc-placement.json", cpu_llc_placement)
        final = run_inspector(
            args,
            paths,
            diagnostic_client_environment(args, client_env, 2),
            paths.bundle / "inspection-after.log",
        )
        current_protocol = (
            validate_current_protocol(final)
            if args.serving_transport == "cxl" and args.payload_persistence_owner == "writer-receipt"
            else None
        )
        semantic = validate_final_inspection(
            final,
            args.write_arena_slots,
            pool_geometry.max_extents,
            args.lifecycle_trace == "full",
        )
        pool_after_snapshots = [
            pool_snapshot(
                pool,
                pool_geometry,
                pool_offset=pool_offsets[server],
                pool_length=pool_lengths[server],
            )
            for server, pool in enumerate(pools)
        ]
        pool_after = aggregate_pool_snapshots(pool_after_snapshots)
        live = semantic["audit"]["backend_live_extents"]
        if pool_after["live_extents"] != live:
            raise RunnerError("pool live-extent count disagrees with lifecycle audit")
        allocated_bytes = semantic["audit"]["backend_allocated_bytes"]
        if allocated_bytes % EXTENT_PAGE_BYTES:
            raise RunnerError("backend allocation is not extent-page aligned")
        if pool_after["allocated_pages"] != allocated_bytes // EXTENT_PAGE_BYTES:
            raise RunnerError("pool allocated-page count disagrees with lifecycle audit")
        if pool_after["allocated_pages"] < live:
            raise RunnerError("a live lifecycle extent has no physical page")
        final_servers = inspection_servers(final)
        if len(final_servers) != len(pool_after_snapshots):
            raise RunnerError("inspection and pool server counts differ")
        for server, (inspection, snapshot) in enumerate(
            zip(final_servers, pool_after_snapshots)
        ):
            server_audit = inspection["audit"]
            if snapshot["live_extents"] != counter_value(
                server_audit, "backend_live_extents"
            ):
                raise RunnerError(f"server {server} pool live-extent count disagrees with audit")
            server_allocated = counter_value(server_audit, "backend_allocated_bytes")
            if server_allocated % EXTENT_PAGE_BYTES:
                raise RunnerError(f"server {server} backend allocation is not page aligned")
            if snapshot["allocated_pages"] != server_allocated // EXTENT_PAGE_BYTES:
                raise RunnerError(f"server {server} pool allocation disagrees with audit")

        placement = None
        negative_placement = None
        if args.claim == "cxl-numa-samehost":
            placements = []
            negative_placements = []
            for server, pool in enumerate(pools):
                suffix = "" if args.server_count == 1 else f"-server-{server}"
                current = run_placement(
                    paths,
                    pool,
                    args.memory_node,
                    paths.bundle / f"pool-placement{suffix}.json",
                    placement_minimum_data_pages(pool_after_snapshots[server]),
                    pool_offsets[server],
                    pool_lengths[server],
                )
                if (
                    current["rc"] != 0
                    or not current["record"]
                    or not current["record"].get("accepted")
                ):
                    raise RunnerError(
                        f"server {server} expected-node lifecycle pool placement was rejected: "
                        f"{placement_rejection_detail(current)}"
                    )
                negative = run_placement(
                    paths,
                    pool,
                    args.wrong_node,
                    paths.bundle / f"pool-placement-negative{suffix}.json",
                    1,
                    pool_offsets[server],
                    pool_lengths[server],
                )
                if (
                    negative["rc"] != 2
                    or not negative["record"]
                    or negative["record"].get("accepted")
                ):
                    raise RunnerError(
                        f"server {server} wrong-node placement control did not reject with rc 2: "
                        f"{placement_rejection_detail(negative)}"
                    )
                placements.append(current)
                negative_placements.append(negative)
            placement = placements[0] if args.server_count == 1 else placements
            negative_placement = (
                negative_placements[0]
                if args.server_count == 1
                else negative_placements
            )

        trace_summaries = (
            [parse_trace(trace, args.run_id) for trace in traces]
            if args.lifecycle_trace == "full"
            else [
                {"mode": "off", "event_count": 0, "path": str(trace)}
                for trace in traces
            ]
        )
        trace_summary = (
            trace_summaries[0]
            if args.server_count == 1
            else {
                "servers": trace_summaries,
                "event_count": sum(summary["event_count"] for summary in trace_summaries),
            }
        )
        if semantic["audit"]["trace_events"] != trace_summary["event_count"]:
            raise RunnerError("lifecycle trace event count disagrees with server audit")
        for server, (inspection, summary) in enumerate(
            zip(final_servers, trace_summaries)
        ):
            if counter_value(inspection["audit"], "trace_events") != summary["event_count"]:
                raise RunnerError(f"server {server} trace event count disagrees with audit")
        posix_summary = parse_posix_summaries(posix_dir, args.mpi_ranks)
        cxl_serving = (
            validate_cxl_serving_records(
                posix_summary["records"],
                args.mpi_ranks,
                args.serving_cursor_mode,
                args.serving_cq_wait_mode,
            )
            if getattr(args, "serving_transport", "legacy") == "cxl"
            else None
        )
        native_writer_persistence = (
            validate_native_writer_persistence(posix_summary) if cxl_serving else None
        )
        posix_coverage = validate_extended_posix_coverage(posix_summary, args.mpi_ranks)
        coherent_read_cache = (
            validate_coherent_read_cache(posix_summary)
            if args.client_read_cache == "on"
            else validate_uncached_direct_read(posix_summary)
        )
        lifecycle_rpc = analyze_lifecycle_rpc_costs(posix_summary)
        result_path = results / "result.txt"
        if not result_path.is_file():
            raise RunnerError("IO500 did not create result.txt")
        result_config = results / "config.ini"
        if not result_config.is_file():
            raise RunnerError("IO500 did not preserve its effective config.ini")
        io500_result = parse_io500_result(result_path, args.mpi_ranks)
        io500_result["find_accesses"] = validate_find_accesses(results, args.mpi_ranks)
        validate_find_coverage(
            io500_result, str(preflight_record["config"]["profile"])
        )
        verifier_result = command_result(
            [str(paths.verifier), str(result_config), str(result_path), "1"],
            cwd=paths.io500.parent,
            timeout=300,
        )
        (paths.bundle / "io500-verify.log").write_text(
            verifier_result["stdout"] + verifier_result["stderr"], encoding="utf-8"
        )
        axes = validate_workload_axes(
            io500_rc,
            io500_result,
            verifier_result,
            args.mpi_ranks,
            str(preflight_record["config"]["profile"]),
        )
        io500_text = io500_log.read_text(encoding="utf-8", errors="replace")
        system_sync_bridge = (
            validate_system_sync_bridge(io500_text, posix_summary, args.mpi_ranks)
            if getattr(args, "serving_transport", "legacy") == "cxl"
            else None
        )
        if CLIENT_ERROR_PATTERN.search(io500_text):
            raise RunnerError("IO500 log contains a client error signature")
        authority_idle = []
        for server, server_log in enumerate(server_logs):
            server_text = server_log.read_text(encoding="utf-8", errors="replace")
            if cxl_serving:
                authority_idle.append(validate_authority_idle_policy(
                    server_text, getattr(args, "serving_authority_wait_mode", "timer_sleep")
                ))
            if FATAL_SERVER_PATTERN.search(server_text):
                raise RunnerError(
                    f"server {server} log contains a fatal or wrong-path signature"
                )

        if cxl_serving:
            cxl_serving["authority_idle"] = authority_idle
        server_stops = [stop_owned_process(process) for process in server_processes]
        server_processes.clear()
        occupied = [
            args.server_port + server
            for server in range(args.server_count)
            if not port_is_free(args.server_port + server)
        ]
        if any(not stop["absent"] for stop in server_stops) or occupied:
            raise RunnerError(f"owned servers or listeners remain after stop: {occupied}")
        server_stop = server_stops[0] if args.server_count == 1 else server_stops
        remaining_workloads = executable_users((paths.server, paths.io500))
        if remaining_workloads:
            raise RunnerError(f"workload processes remain after stop: {remaining_workloads}")
        for server, (server_dir, pool) in enumerate(zip(server_dirs, pools)):
            destination = (
                paths.bundle / "server-state"
                if args.server_count == 1
                else paths.bundle / f"server-{server}-state"
            )
            copy_server_state(server_dir, destination, pool)

        after_ras = ras_snapshot()
        after_host = host_snapshot(paths.run_root.parent, paths.allowed_root)
        delta = ras_delta(before_ras, after_ras)
        write_json(paths.bundle / "ras-after.json", after_ras)
        write_json(paths.bundle / "ras-delta.json", delta)
        write_json(paths.bundle / "host-after.json", after_host)
        if not delta["accepted"]:
            raise RunnerError("new RAS or EDAC evidence appeared during the workload")

        cleanup = cleanup_owned_run(paths.run_root, token)
        if not cleanup["absent"]:
            raise RunnerError("owned run root remains after cleanup")
        hardware_claim = {
            "native-riscv64-file-backed": "native-riscv64 file-backed lifecycle workload",
            "x86_64-file-backed": "x86_64 file-backed functional lifecycle workload",
            "cxl-numa-samehost": "same-host volatile CXL-NUMA lifecycle workload",
        }[args.claim]
        result = {
            "schema_version": RUN_SCHEMA,
            "verdict": "accepted",
            "current_protocol": current_protocol,
            "native_writer_persistence": native_writer_persistence,
            "claim": args.claim,
            "run_id": args.run_id,
            "io500_command": io500_command,
            "io500_rc": io500_rc,
            "io500_result": io500_result,
            "verifier": {
                "command": verifier_result["command"],
                "rc": verifier_result["rc"],
            },
            "validity_axes": {**axes, "hardware_claim": hardware_claim},
            "checker_predecessor": {
                "real_elle_observed": "7/7 accepted",
                "real_elle_negative": "7/7 rejected",
                "rerun_inside_io500": False,
            },
            "inspection_before": fresh,
            "inspection_after": final,
            "posix_directory_smoke": directory_smoke,
            "trace": trace_summary,
            "posix_path": posix_summary,
            "cxl_serving": cxl_serving,
            "system_sync_bridge": system_sync_bridge,
            "cxl_layout": cxl_layout,
            "cpu_llc_placement": cpu_llc_placement,
            "server_runtime_workers": args.server_runtime_workers,
            "posix_coverage": posix_coverage,
            "coherent_read_cache": coherent_read_cache,
            "lifecycle_rpc": lifecycle_rpc,
            "pool_before": pool_before,
            "pool_after": pool_after,
            "placement": (
                [entry["record"] for entry in placement]
                if isinstance(placement, list)
                else placement["record"] if placement else None
            ),
            "negative_placement": (
                [entry["record"] for entry in negative_placement]
                if isinstance(negative_placement, list)
                else negative_placement["record"] if negative_placement else None
            ),
            "ras_delta": delta,
            "server_stop": server_stop,
            "remaining_workloads": remaining_workloads,
            "cleanup": cleanup,
            "started_host": before_host,
            "finished_host": after_host,
        }
        write_json(paths.bundle / "result.json", result)
        boundary = (
            f"Accepted claim: {hardware_claim}.\n"
            + (
                "This package used the verifier-clean official 300-second IO500 profile.\n"
                if axes["official_profile"]
                else "This is an expected-INVALID workload/program-path result, not an IO500 score.\n"
            )
            + "It does not prove full filesystem consistency, persistent CXL/DAX, cross-host "
            "shared access, hardware revoke, safe cross-owner reuse, or physical CXL/NAND performance.\n"
        )
        (paths.bundle / "claim-boundary.txt").write_text(boundary, encoding="utf-8")
    except Exception as error:
        failure = error
    finally:
        for server_process in server_processes:
            stop_owned_process(server_process)
        mpi_cleanup_path = paths.bundle / "io500-process-cleanup.json"
        mpi_live = mpi_cleanup_path.exists() and not read_json(mpi_cleanup_path).get("absent", False)
        if mpi_live:
            cleanup = {"absent": False, "run_root": str(paths.run_root),
                       "reason": "MPI session cleanup is incomplete; region retained"}
            if failure is None:
                failure = RunnerError("MPI session cleanup is incomplete")
        if paths.run_root.exists() and cleanup is None:
            try:
                cleanup = cleanup_owned_run(paths.run_root, token)
            except Exception as cleanup_error:
                if failure is None:
                    failure = cleanup_error
        if failure is not None:
            write_json(
                paths.bundle / "failure.json",
                {
                    "schema_version": RUN_SCHEMA,
                    "verdict": "rejected",
                    "error": str(failure),
                    "failed_at": utc_now(),
                    "cleanup": cleanup,
                },
            )
    if failure is not None:
        raise failure
    assert result is not None
    return result


def add_common_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--claim",
        choices=(
            "native-riscv64-file-backed",
            "x86_64-file-backed",
            "cxl-numa-samehost",
        ),
        required=True,
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--run-root", required=True)
    parser.add_argument("--bundle-dir", required=True)
    parser.add_argument("--allowed-root", required=True)
    parser.add_argument("--server-bin", required=True)
    parser.add_argument("--intercept-so", required=True)
    parser.add_argument("--inspector-bin", required=True)
    parser.add_argument("--io500-bin", required=True)
    parser.add_argument("--io500-verify", required=True)
    parser.add_argument("--mpirun", required=True)
    parser.add_argument("--config-source", default=str(CONFIG_SOURCE))
    parser.add_argument("--server-port", type=int, default=3345)
    parser.add_argument("--server-count", type=int, choices=(1, 2), default=1)
    parser.add_argument("--server-runtime-workers", type=int, choices=range(1, 65), default=4,
                        help="Tokio workers per server; independent of physical CPU affinity")
    parser.add_argument("--mpi-ranks", type=int, default=2)
    parser.add_argument(
        "--pool-data-gib",
        type=int,
        default=DEFAULT_POOL_DATA_GIB,
        help="data capacity of each lifecycle pool in GiB",
    )
    parser.add_argument(
        "--pool-max-extents",
        type=int,
        default=DEFAULT_LIFECYCLE_MAX_EXTENTS,
        help="extent/publication descriptor capacity of each lifecycle pool",
    )
    parser.add_argument("--build-manifest", help="verify and retain native source and binary identities")
    parser.add_argument("--durability-profile", choices=("d-before-v", "coherent-seal-no-writeback"), default="d-before-v")
    parser.add_argument("--payload-persistence-owner", choices=("writer-before-visibility", "writer-receipt"), default="writer-before-visibility")
    parser.add_argument("--close-batch-mode", choices=("immediate", "batched"), default="batched")
    parser.add_argument(
        "--packed-small-segments",
        choices=("off", "on"),
        default="off",
        help="select layout v6 baseline or layout v7 packed 4 KiB cells",
    )
    parser.add_argument(
        "--small-segment-count",
        type=int,
        default=0,
        help=(
            "layout-v7 2 MiB segment count; zero deterministically reserves half "
            "of --pool-data-gib for 4 KiB cells"
        ),
    )
    parser.add_argument(
        "--write-arena-slots",
        type=int,
        default=DEFAULT_WRITE_ARENA_SLOTS,
        help=(
            "owner-private DAX extents per server and semantic size-class refill; "
            "zero disables the fast path"
        ),
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=DEFAULT_RUNNER_WATCHDOG_SECONDS,
        help=(
            "whole-run safety watchdog in seconds; this does not replace or "
            "shorten IO500's per-phase stonewall time"
        ),
    )
    parser.add_argument(
        "--lifecycle-trace",
        choices=("full", "off"),
        default="full",
        help="full transition evidence, or aggregate-only performance measurement",
    )
    parser.add_argument(
        "--client-read-cache",
        choices=("on", "off"),
        default="on",
        help="enable the client mapping cache; the server publication plane remains enabled",
    )
    parser.add_argument(
        "--read-cache-entries",
        type=int,
        default=DEFAULT_READ_CACHE_ENTRIES,
        help="maximum coherent DAX read mappings retained by each client",
    )
    parser.add_argument("--placement-verifier")
    parser.add_argument("--numactl", default="/usr/bin/numactl")
    parser.add_argument("--cpu-node", type=int)
    parser.add_argument("--memory-node", type=int)
    parser.add_argument("--wrong-node", type=int)
    parser.add_argument(
        "--serving-transport", choices=("legacy", "cxl"), default="legacy"
    )
    parser.add_argument(
        "--serving-cursor-mode", choices=("legacy_shared", "owned"), default="owned"
    )
    parser.add_argument(
        "--serving-cq-wait-mode",
        choices=("timer_sleep", "cooperative_yield"),
        default="timer_sleep",
    )
    parser.add_argument(
        "--serving-authority-wait-mode",
        choices=("timer_sleep", "cooperative_yield"),
        default="timer_sleep",
        help="authority empty-SQ scheduling; independent of client CQ waiting",
    )
    parser.add_argument(
        "--serving-max-clients", type=int, default=DEFAULT_SERVING_MAX_CLIENTS
    )
    parser.add_argument(
        "--region-size-gib", type=int, default=DEFAULT_REGION_SIZE_GIB
    )
    parser.add_argument("--server-cpu", type=int)
    parser.add_argument(
        "--server-cpus",
        help="optional comma-separated server CPU set within --server-cpu's LLC",
    )
    parser.add_argument("--client-cpus")
    parser.add_argument(
        "--rank-launcher",
        default=str(Path(__file__).with_name("giga_native_rank.py")),
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("preflight", "run"):
        child = commands.add_parser(name)
        add_common_arguments(child)
    args = parser.parse_args(argv)
    if args.timeout < 1:
        raise RunnerError("--timeout must be positive")
    if not 1 <= args.mpi_ranks <= MAX_MPI_RANKS:
        raise RunnerError(f"--mpi-ranks must be between 1 and {MAX_MPI_RANKS}")
    if not 1 <= args.pool_data_gib <= 1024:
        raise RunnerError("--pool-data-gib must be between 1 and 1024")
    if not 0 <= args.small_segment_count <= 0xFFFF_FFFF:
        raise RunnerError("--small-segment-count must be between 0 and 2^32-1")
    if args.packed_small_segments == "off" and args.small_segment_count != 0:
        raise RunnerError("--small-segment-count requires --packed-small-segments=on")
    if (args.payload_persistence_owner == "writer-receipt") != (args.durability_profile == "coherent-seal-no-writeback"):
        raise RunnerError("writer-receipt requires coherent-seal-no-writeback and vice versa")
    configured_pool_geometry(args)
    if not 0 <= args.write_arena_slots <= 256:
        raise RunnerError("--write-arena-slots must be between 0 and 256")
    if not 1 <= args.read_cache_entries <= 65_536:
        raise RunnerError("--read-cache-entries must be between 1 and 65536")
    if args.claim == "cxl-numa-samehost":
        for name in ("cpu_node", "memory_node", "wrong_node"):
            value = getattr(args, name)
            if value is None or value < 0:
                raise RunnerError(f"CXL-NUMA run requires non-negative --{name.replace('_', '-')}")
        if args.memory_node == args.wrong_node:
            raise RunnerError("--wrong-node must differ from --memory-node")
    validate_native_cxl_topology(args)
    return args


def main(argv: list[str] | None = None) -> int:
    try:
        args = parse_args(argv)
        paths = resolve_paths(args)
        preflight_record = preflight(args, paths)
        if args.command == "preflight":
            print(json.dumps(preflight_record, sort_keys=True))
            return 0
        result = run_workload(args, paths, preflight_record)
        print(
            json.dumps(
                {
                    "verdict": result["verdict"],
                    "claim": result["claim"],
                    "bundle": str(paths.bundle),
                },
                sort_keys=True,
            )
        )
        return 0
    except Exception as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
