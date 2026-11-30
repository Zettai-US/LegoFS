#!/usr/bin/env python3

from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import mmap
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import time
from typing import Any, NamedTuple


MIB = 1024 * 1024
MODE_NAMES = ("scalar-staged", "batched-staged", "blob")
FILE_SIZE_BYTES = 16 * MIB
APPLICATION_CALL_BYTES = 4 * MIB
STAGING_REGION_BYTES = 8 * MIB
STAGING_SLOT_BYTES = 1 * MIB
ITERATIONS = 1
WORKERS = 1
MODE_TIMEOUT_SECONDS = 10
EXPECTED_PIECES = FILE_SIZE_BYTES // STAGING_SLOT_BYTES
EXPECTED_APPLICATION_CALLS = FILE_SIZE_BYTES // APPLICATION_CALL_BYTES
# Each payload unit uses a prepare/complete pair, and the final counter query
# is itself one control RPC.  Shutdown happens after the counter snapshot.
EXPECTED_SCALAR_CONTROL_OPS = 2 * (EXPECTED_PIECES * 2) + 1
EXPECTED_BATCHED_CONTROL_OPS = 2 * (EXPECTED_APPLICATION_CALLS * 2) + 1
MAX_BATCHED_CONTROL_OPS = EXPECTED_SCALAR_CONTROL_OPS // 2
EXPECTED_BLOB_CONTROL_OPS = EXPECTED_SCALAR_CONTROL_OPS
OWNED_PREFIX = "legofs-fabric-microbench-"
OWNERSHIP_MARKER = ".legofs-fabric-microbench-owned"

STAT_KEYS = (
    "control_ops",
    "control_metadata_bytes",
    "staged_read_ops",
    "staged_read_bytes",
    "staged_write_ops",
    "staged_write_bytes",
    "trusted_direct_read_ops",
    "trusted_direct_read_bytes",
    "trusted_direct_write_ops",
    "trusted_direct_write_bytes",
    "blob_read_ops",
    "blob_read_bytes",
    "blob_write_ops",
    "blob_write_bytes",
    "stale_ref_rejections",
    "epoch_rejections",
    "checksum_failures",
    "lease_rejections",
    "quarantine_events",
    "owner_teardowns",
    "active_leases",
    "quarantined_slots",
)
BENCH_INT_KEYS = (
    "file_size",
    "block_size",
    "iterations",
    "written_bytes",
    "read_bytes",
    "checksum",
)
BENCH_FLOAT_KEYS = (
    "write_secs",
    "read_secs",
    "write_mib_s",
    "read_mib_s",
)
REJECTION_KEYS = (
    "stale_ref_rejections",
    "epoch_rejections",
    "checksum_failures",
    "lease_rejections",
    "quarantine_events",
)


class RunnerError(RuntimeError):
    pass


class NumaPlacement(NamedTuple):
    staging_node: int
    server_node: int
    client_node: int


class NumaRuntime(NamedTuple):
    placement: NumaPlacement
    filesystem: str
    numactl: Path


class OwnedRunRoot:
    def __init__(self, path: Path, token: str):
        self.path = path
        self.token = token

    @classmethod
    def create(cls, path: Path) -> "OwnedRunRoot":
        if path.exists() or path.is_symlink():
            raise RunnerError(f"run root already exists: {path}")
        path = _validated_run_root(path)
        if not path.parent.is_dir():
            raise RunnerError(f"run-root parent does not exist: {path.parent}")
        path.mkdir(mode=0o700)
        token = secrets.token_hex(24)
        try:
            (path / OWNERSHIP_MARKER).write_text(token + "\n", encoding="ascii")
        except Exception:
            path.rmdir()
            raise
        return cls(path, token)


def _validated_run_root(path: Path) -> Path:
    if not path.is_absolute():
        raise RunnerError("run root must be an absolute path")
    path = path.resolve(strict=False)
    if path.name == "" or not path.name.startswith(OWNED_PREFIX):
        raise RunnerError(f"run-root name must start with {OWNED_PREFIX!r}")
    forbidden = {Path("/"), Path.home().resolve()}
    if path in forbidden:
        raise RunnerError(f"unsafe run root: {path}")
    return path


def remove_owned_run_root(path: Path, token: str) -> None:
    path = _validated_run_root(path)
    marker = path / OWNERSHIP_MARKER
    if path.is_symlink() or not path.is_dir() or not marker.is_file():
        raise RunnerError(f"run root has no valid ownership marker: {path}")
    try:
        recorded = marker.read_text(encoding="ascii").strip()
    except OSError as error:
        raise RunnerError(f"cannot read ownership marker: {error}") from error
    if not secrets.compare_digest(recorded, token):
        raise RunnerError(f"run-root ownership marker does not match: {path}")
    shutil.rmtree(path)


def mode_environment(mode: str, device: Path, address: str) -> dict[str, str]:
    if mode not in MODE_NAMES:
        raise RunnerError(f"unknown fabric microbenchmark mode: {mode}")
    staged = mode != "blob"
    batched = mode == "batched-staged"
    return {
        "LEGOFS_FABRIC_MICROBENCH_MODE": mode,
        "LEGOFS_SERVER_ADDR": address,
        "LEGOFS_SERVERS": address,
        "LEGOFS_BACKEND": "memory",
        "LEGOFS_DISABLE_WAL": "1",
        "LEGOFS_WAL": "0",
        "LEGOFS_SNAPSHOT_EVERY": "1000000",
        "LEGOFS_FABRIC_REGION_SIZE": str(STAGING_REGION_BYTES),
        "LEGOFS_FABRIC_DEVICE": str(device),
        "LEGOFS_FABRIC_SLOT_SIZE": str(STAGING_SLOT_BYTES),
        "LEGOFS_FABRIC_STAGED_IO": "1" if staged else "0",
        "LEGOFS_FABRIC_BATCHED_IO": "1" if batched else "0",
        "LEGOFS_DISABLE_FABRIC_MMAP": "0",
        "LEGOFS_BENCH_FILE_SIZE": str(FILE_SIZE_BYTES),
        "LEGOFS_BENCH_BLOCK_SIZE": str(APPLICATION_CALL_BYTES),
        "LEGOFS_BENCH_ITERATIONS": str(ITERATIONS),
        "LEGOFS_BENCH_PATH": f"/fabric-microbench-{mode}.dat",
        "LEGOFS_TRACK_OPEN_SET": "1",
        "RUST_LOG": "warn",
    }


def _parse_linux_list(value: str) -> set[int]:
    values: set[int] = set()
    for field in value.strip().split(","):
        if not field:
            continue
        bounds = field.split("-", 1)
        try:
            start = int(bounds[0], 10)
            end = int(bounds[1], 10) if len(bounds) == 2 else start
        except ValueError as error:
            raise RunnerError(f"invalid Linux CPU/node list: {value!r}") from error
        if start < 0 or end < start:
            raise RunnerError(f"invalid Linux CPU/node list: {value!r}")
        values.update(range(start, end + 1))
    return values


def _status_list(status: str, key: str) -> set[int]:
    prefix = key + ":"
    matches = [
        line.split(":", 1)[1].strip()
        for line in status.splitlines()
        if line.startswith(prefix)
    ]
    if len(matches) != 1:
        raise RunnerError(f"missing or duplicate {key} in /proc/self/status")
    return _parse_linux_list(matches[0])


def _validate_numa_nodes(
    placement: NumaPlacement,
    online_text: str,
    status_text: str,
    cpu_lists: dict[int, str],
) -> None:
    online = _parse_linux_list(online_text)
    allowed_memories = _status_list(status_text, "Mems_allowed_list")
    allowed_cpus = _status_list(status_text, "Cpus_allowed_list")
    roles = (
        ("staging", placement.staging_node),
        ("server", placement.server_node),
        ("client", placement.client_node),
    )
    for role, node in roles:
        if node not in online:
            raise RunnerError(f"{role} NUMA node {node} is not online")
        if node not in allowed_memories:
            raise RunnerError(f"{role} NUMA node {node} is not allowed by the current memset")
        if node not in cpu_lists:
            raise RunnerError(f"missing CPU list for NUMA node {node}")
    for role, node in roles[1:]:
        node_cpus = _parse_linux_list(cpu_lists[node])
        if not node_cpus.intersection(allowed_cpus):
            raise RunnerError(f"{role} node {node} has no allowed CPU in the current cpuset")


def _decode_mountinfo_path(value: str) -> str:
    for encoded, decoded in (("\\040", " "), ("\\011", "\t"), ("\\012", "\n"), ("\\134", "\\")):
        value = value.replace(encoded, decoded)
    return value


def _require_tmpfs(path: Path, mountinfo_text: str) -> str:
    path = path.resolve(strict=False)
    matches: list[tuple[int, str]] = []
    for line in mountinfo_text.splitlines():
        try:
            left, right = line.split(" - ", 1)
            left_fields = left.split()
            filesystem = right.split()[0]
            mount_point = Path(_decode_mountinfo_path(left_fields[4])).resolve(strict=False)
        except (IndexError, ValueError):
            continue
        if path == mount_point or mount_point in path.parents:
            matches.append((len(mount_point.parts), filesystem))
    if not matches:
        raise RunnerError(f"cannot determine filesystem for NUMA run root: {path}")
    filesystem = max(matches)[1]
    if filesystem != "tmpfs":
        raise RunnerError(f"NUMA run root must be on tmpfs, found {filesystem}: {path}")
    return filesystem


def _pinned_command(binary: Path, node: int, numactl: Path) -> list[str]:
    return [
        str(numactl),
        f"--cpunodebind={node}",
        f"--membind={node}",
        "--",
        str(binary),
    ]


_STAGING_TOUCH_PROGRAM = """
import mmap
import sys

path = sys.argv[1]
length = int(sys.argv[2])
with open(path, "r+b", buffering=0) as staging:
    with mmap.mmap(
        staging.fileno(),
        length,
        flags=mmap.MAP_SHARED,
        prot=mmap.PROT_READ | mmap.PROT_WRITE,
    ) as mapping:
        for offset in range(0, length, mmap.PAGESIZE):
            mapping[offset] = 0
""".strip()


def _staging_touch_command(device: Path, node: int, numactl: Path) -> list[str]:
    return [
        str(numactl),
        f"--membind={node}",
        "--",
        sys.executable,
        "-c",
        _STAGING_TOUCH_PROGRAM,
        str(device),
        str(STAGING_REGION_BYTES),
    ]


def _allocate_staging_on_node(device: Path, node: int, numactl: Path) -> None:
    command = _staging_touch_command(device, node, numactl)
    try:
        completed = subprocess.run(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=MODE_TIMEOUT_SECONDS,
            check=False,
        )
    except subprocess.TimeoutExpired as error:
        raise RunnerError(
            f"staging allocation on NUMA node {node} exceeded "
            f"{MODE_TIMEOUT_SECONDS} seconds"
        ) from error
    if completed.returncode != 0:
        raise RunnerError(
            f"staging allocation on NUMA node {node} failed rc={completed.returncode}: "
            f"{completed.stdout[-2000:]}"
        )


class StagingPlacementProbe:
    def __init__(self, device: Path):
        self._file = device.open("r+b", buffering=0)
        try:
            self._mapping = mmap.mmap(
                self._file.fileno(),
                STAGING_REGION_BYTES,
                flags=mmap.MAP_SHARED,
                prot=mmap.PROT_READ | mmap.PROT_WRITE,
            )
        except Exception:
            self._file.close()
            raise
        self._address = ctypes.addressof(ctypes.c_ubyte.from_buffer(self._mapping))

    def snapshot(self) -> dict[str, Any]:
        for offset in range(0, STAGING_REGION_BYTES, mmap.PAGESIZE):
            self._mapping[offset] = self._mapping[offset]
        try:
            numa_maps = Path("/proc/self/numa_maps").read_text(
                encoding="ascii", errors="replace"
            )
        except OSError as error:
            raise RunnerError(f"cannot read /proc/self/numa_maps: {error}") from error
        return _numa_snapshot_from_text(numa_maps, self._address)

    def close(self) -> None:
        self._mapping.close()
        self._file.close()


def _numa_snapshot_from_text(numa_maps: str, mapping_address: int) -> dict[str, Any]:
    matches: list[list[str]] = []
    for line in numa_maps.splitlines():
        fields = line.split()
        if not fields:
            continue
        try:
            address = int(fields[0], 16)
        except ValueError:
            continue
        if address == mapping_address:
            matches.append(fields)
    if len(matches) != 1:
        raise RunnerError(
            f"expected one numa_maps entry for mapping {mapping_address:x}, found {len(matches)}"
        )

    pages_by_node: dict[str, int] = {}
    page_size_kib: int | None = None
    for field in matches[0][1:]:
        if field.startswith("kernelpagesize_kB="):
            try:
                page_size_kib = int(field.split("=", 1)[1], 10)
            except ValueError as error:
                raise RunnerError(f"invalid numa_maps page size: {field}") from error
            continue
        if not field.startswith("N") or "=" not in field:
            continue
        node_text, pages_text = field[1:].split("=", 1)
        try:
            node = int(node_text, 10)
            pages = int(pages_text, 10)
        except ValueError as error:
            raise RunnerError(f"invalid numa_maps node field: {field}") from error
        if node < 0 or pages < 0 or str(node) in pages_by_node:
            raise RunnerError(f"invalid or duplicate numa_maps node field: {field}")
        pages_by_node[str(node)] = pages
    if page_size_kib is None or page_size_kib <= 0:
        raise RunnerError("numa_maps entry has no valid kernelpagesize_kB")
    resident_bytes = sum(pages_by_node.values()) * page_size_kib * 1024
    return {
        "resident_bytes": resident_bytes,
        "pages_by_node": pages_by_node,
    }


def _validate_placement_snapshot(
    snapshot: dict[str, Any], target_node: int, phase: str
) -> None:
    resident_bytes = snapshot.get("resident_bytes")
    pages_by_node = snapshot.get("pages_by_node")
    if resident_bytes != STAGING_REGION_BYTES:
        raise RunnerError(
            f"{phase} placement resident_bytes={resident_bytes}, expected {STAGING_REGION_BYTES}"
        )
    if not isinstance(pages_by_node, dict):
        raise RunnerError(f"{phase} placement has invalid pages_by_node")
    outside = {
        node: pages
        for node, pages in pages_by_node.items()
        if node != str(target_node) and pages != 0
    }
    if outside:
        raise RunnerError(
            f"{phase} placement has pages outside target node {target_node}: {outside}"
        )
    if pages_by_node.get(str(target_node), 0) <= 0:
        raise RunnerError(f"{phase} placement has no pages on target node {target_node}")


def _placement_result(
    filesystem: str,
    placement: NumaPlacement,
    before: dict[str, Any],
    after: dict[str, Any],
) -> dict[str, Any]:
    _validate_placement_snapshot(before, placement.staging_node, "before")
    _validate_placement_snapshot(after, placement.staging_node, "after")
    if before != after:
        raise RunnerError("staging placement changed after the workload")
    return {
        "filesystem": filesystem,
        "staging_node": placement.staging_node,
        "server_node": placement.server_node,
        "client_node": placement.client_node,
        "before": before,
        "after": after,
        "status": "PASS",
    }


def _parse_assignments(line: str, prefix: str) -> dict[str, str]:
    if not line.startswith(prefix):
        raise RunnerError(f"expected {prefix!r} output line")
    assignments: dict[str, str] = {}
    for field in line[len(prefix) :].strip().split():
        if "=" not in field:
            raise RunnerError(f"malformed {prefix} field: {field!r}")
        key, value = field.split("=", 1)
        if not key or key in assignments:
            raise RunnerError(f"duplicate or empty {prefix} field: {field!r}")
        assignments[key] = value
    return assignments


def _one_prefixed_line(lines: list[str], prefix: str) -> str:
    matches = [line for line in lines if line.startswith(prefix)]
    if len(matches) != 1:
        raise RunnerError(f"expected exactly one {prefix} line, found {len(matches)}")
    return matches[0]


def _parse_stats(line: str, prefix: str, *, server: bool) -> dict[str, int]:
    assignments = _parse_assignments(line, prefix)
    if server:
        if assignments.pop("server", None) != "0":
            raise RunnerError("fabric microbenchmark requires exactly server=0")
    missing = [key for key in STAT_KEYS if key not in assignments]
    if missing:
        raise RunnerError(f"missing fabric statistics: {', '.join(missing)}")
    stats: dict[str, int] = {}
    for key in STAT_KEYS:
        try:
            value = int(assignments.pop(key), 10)
        except ValueError as error:
            raise RunnerError(f"non-integer fabric statistic: {key}") from error
        if value < 0:
            raise RunnerError(f"negative fabric statistic: {key}")
        stats[key] = value
    if assignments:
        raise RunnerError(f"unknown fabric statistics: {', '.join(sorted(assignments))}")
    return stats


def _parse_benchmark(line: str) -> dict[str, Any]:
    assignments = _parse_assignments(line, "legofs_bench")
    benchmark: dict[str, Any] = {}
    for key in BENCH_INT_KEYS:
        try:
            value = int(assignments.pop(key), 10)
        except KeyError as error:
            raise RunnerError(f"missing benchmark field: {key}") from error
        except ValueError as error:
            raise RunnerError(f"non-integer benchmark field: {key}") from error
        if value < 0:
            raise RunnerError(f"negative benchmark field: {key}")
        benchmark[key] = value
    for key in BENCH_FLOAT_KEYS:
        try:
            value = float(assignments.pop(key))
        except KeyError as error:
            raise RunnerError(f"missing benchmark field: {key}") from error
        except ValueError as error:
            raise RunnerError(f"non-numeric benchmark field: {key}") from error
        if value < 0:
            raise RunnerError(f"negative benchmark field: {key}")
        benchmark[key] = value
    if assignments:
        raise RunnerError(f"unknown benchmark fields: {', '.join(sorted(assignments))}")
    return benchmark


def parse_mode_output(mode: str, output: str) -> dict[str, Any]:
    if mode not in MODE_NAMES:
        raise RunnerError(f"unknown fabric microbenchmark mode: {mode}")
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    return {
        "mode": mode,
        "benchmark": _parse_benchmark(_one_prefixed_line(lines, "legofs_bench ")),
        "client_stats": _parse_stats(
            _one_prefixed_line(lines, "legofs_fabric_client_stats "),
            "legofs_fabric_client_stats",
            server=False,
        ),
        "server_stats": _parse_stats(
            _one_prefixed_line(lines, "legofs_fabric_server_stats "),
            "legofs_fabric_server_stats",
            server=True,
        ),
    }


def _require_zero(stats: dict[str, int], keys: tuple[str, ...], context: str) -> None:
    nonzero = {key: stats[key] for key in keys if stats[key] != 0}
    if nonzero:
        details = ", ".join(f"{key}={value}" for key, value in nonzero.items())
        raise RunnerError(f"{context}: {details}")


def _validate_mode(mode: str, result: dict[str, Any]) -> None:
    benchmark = result["benchmark"]
    expected_benchmark = {
        "file_size": FILE_SIZE_BYTES,
        "block_size": APPLICATION_CALL_BYTES,
        "iterations": ITERATIONS,
        "written_bytes": FILE_SIZE_BYTES,
        "read_bytes": FILE_SIZE_BYTES,
    }
    for key, expected in expected_benchmark.items():
        if benchmark.get(key) != expected:
            raise RunnerError(
                f"{mode} benchmark {key}={benchmark.get(key)!r}, expected {expected}"
            )

    client = result["client_stats"]
    server = result["server_stats"]
    for side, stats in (("client", client), ("server", server)):
        _require_zero(stats, REJECTION_KEYS, f"{mode} {side} reported a fabric rejection")
        _require_zero(
            stats,
            ("active_leases", "quarantined_slots"),
            f"{mode} {side} did not release every fabric lease",
        )
        _require_zero(
            stats,
            (
                "trusted_direct_read_ops",
                "trusted_direct_read_bytes",
                "trusted_direct_write_ops",
                "trusted_direct_write_bytes",
            ),
            f"{mode} used the wrong payload path",
        )

    if client["control_ops"] != 0 or client["control_metadata_bytes"] != 0:
        raise RunnerError(f"{mode} client unexpectedly reported server control counters")

    if mode in ("scalar-staged", "batched-staged"):
        for side, stats in (("client", client), ("server", server)):
            expected = {
                "staged_read_ops": EXPECTED_PIECES,
                "staged_read_bytes": FILE_SIZE_BYTES,
                "staged_write_ops": EXPECTED_PIECES,
                "staged_write_bytes": FILE_SIZE_BYTES,
            }
            for key, value in expected.items():
                if stats[key] != value:
                    raise RunnerError(f"{mode} {side} {key}={stats[key]}, expected {value}")
            _require_zero(
                stats,
                ("blob_read_ops", "blob_read_bytes", "blob_write_ops", "blob_write_bytes"),
                f"{mode} used the wrong payload path",
            )
    else:
        for side, stats in (("client", client), ("server", server)):
            expected = {
                "blob_read_ops": EXPECTED_PIECES,
                "blob_read_bytes": FILE_SIZE_BYTES,
                "blob_write_ops": EXPECTED_PIECES,
                "blob_write_bytes": FILE_SIZE_BYTES,
            }
            for key, value in expected.items():
                if stats[key] != value:
                    raise RunnerError(f"{mode} {side} {key}={stats[key]}, expected {value}")
            _require_zero(
                stats,
                (
                    "staged_read_ops",
                    "staged_read_bytes",
                    "staged_write_ops",
                    "staged_write_bytes",
                ),
                f"{mode} used the wrong payload path",
            )


def validate_results(results: dict[str, dict[str, Any]]) -> dict[str, Any]:
    if tuple(results) != MODE_NAMES:
        raise RunnerError(f"results must contain modes in this order: {', '.join(MODE_NAMES)}")
    for mode in MODE_NAMES:
        _validate_mode(mode, results[mode])

    checksums = {results[mode]["benchmark"]["checksum"] for mode in MODE_NAMES}
    if len(checksums) != 1:
        raise RunnerError("benchmark checksum differs between payload modes")

    scalar = results["scalar-staged"]["server_stats"]["control_ops"]
    batched = results["batched-staged"]["server_stats"]["control_ops"]
    blob = results["blob"]["server_stats"]["control_ops"]
    if scalar != EXPECTED_SCALAR_CONTROL_OPS:
        raise RunnerError(
            f"scalar-staged control_ops={scalar}, expected {EXPECTED_SCALAR_CONTROL_OPS}"
        )
    if batched != EXPECTED_BATCHED_CONTROL_OPS:
        raise RunnerError(
            f"batched-staged control_ops={batched}, expected {EXPECTED_BATCHED_CONTROL_OPS}"
        )
    if blob != EXPECTED_BLOB_CONTROL_OPS:
        raise RunnerError(f"blob control_ops={blob}, expected {EXPECTED_BLOB_CONTROL_OPS}")

    reduction = 100.0 * (scalar - batched) / scalar
    return {
        "checksums_equal": True,
        "checksum": next(iter(checksums)),
        "scalar_control_ops": scalar,
        "batched_control_ops": batched,
        "batched_expected_control_ops": EXPECTED_BATCHED_CONTROL_OPS,
        "batched_control_limit": MAX_BATCHED_CONTROL_OPS,
        "blob_control_ops": blob,
        "batched_control_reduction_percent": round(reduction, 3),
    }


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _wait_for_server(process: subprocess.Popen[Any], address: str) -> None:
    host, port_text = address.rsplit(":", 1)
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RunnerError(f"legofs-server exited during startup with rc={process.returncode}")
        try:
            with socket.create_connection((host, int(port_text)), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RunnerError(f"legofs-server did not listen at {address}")


def _stop_owned_process(process: subprocess.Popen[Any]) -> None:
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=2.0)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=2.0)


def _server_log_tail(path: Path) -> str:
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return ""
    return "\n".join(lines[-30:])


def run_mode(
    mode: str,
    run_root: Path,
    server_binary: Path,
    bench_binary: Path,
    address: str,
    numa_runtime: NumaRuntime | None = None,
) -> dict[str, Any]:
    mode_dir = run_root / mode
    mode_dir.mkdir(mode=0o700)
    device = mode_dir / "staging-region.bin"
    with device.open("xb") as staging:
        staging.truncate(STAGING_REGION_BYTES)
    server_log = mode_dir / "server.log"
    process: subprocess.Popen[Any] | None = None
    probe: StagingPlacementProbe | None = None
    before: dict[str, Any] | None = None
    after: dict[str, Any] | None = None
    output = ""
    try:
        if numa_runtime is not None:
            _allocate_staging_on_node(
                device,
                numa_runtime.placement.staging_node,
                numa_runtime.numactl,
            )
            probe = StagingPlacementProbe(device)
            before = probe.snapshot()
            _validate_placement_snapshot(
                before, numa_runtime.placement.staging_node, "before"
            )

        environment = os.environ.copy()
        environment.update(mode_environment(mode, device, address))
        server_command = [str(server_binary)]
        bench_command = [str(bench_binary)]
        if numa_runtime is not None:
            server_command = _pinned_command(
                server_binary,
                numa_runtime.placement.server_node,
                numa_runtime.numactl,
            )
            bench_command = _pinned_command(
                bench_binary,
                numa_runtime.placement.client_node,
                numa_runtime.numactl,
            )

        try:
            with server_log.open("wb") as log:
                process = subprocess.Popen(
                    server_command,
                    env=environment,
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                )
                _wait_for_server(process, address)
                try:
                    completed = subprocess.run(
                        bench_command,
                        env=environment,
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT,
                        text=True,
                        timeout=MODE_TIMEOUT_SECONDS,
                        check=False,
                    )
                except subprocess.TimeoutExpired as error:
                    output = error.stdout or ""
                    if isinstance(output, bytes):
                        output = output.decode("utf-8", errors="replace")
                    raise RunnerError(
                        f"{mode} exceeded the {MODE_TIMEOUT_SECONDS}-second limit"
                    ) from error
                output = completed.stdout
                if completed.returncode != 0:
                    raise RunnerError(
                        f"{mode} legofs-bench exited rc={completed.returncode}:\n"
                        f"{output[-4000:]}"
                    )
        except RunnerError as error:
            tail = _server_log_tail(server_log)
            if tail:
                raise RunnerError(f"{error}\nserver log tail:\n{tail}") from error
            raise
        finally:
            if process is not None:
                _stop_owned_process(process)

        parsed = parse_mode_output(mode, output)
        if numa_runtime is not None:
            if probe is None or before is None:
                raise RunnerError("internal error: missing NUMA placement probe")
            after = probe.snapshot()
            parsed["placement"] = _placement_result(
                numa_runtime.filesystem,
                numa_runtime.placement,
                before,
                after,
            )
        parsed["bench_output_sha256"] = _sha256_text(output)
        parsed["server_log_sha256"] = _sha256_file(server_log)
    finally:
        if probe is not None:
            probe.close()
    shutil.rmtree(mode_dir)
    return parsed


def _parse_arguments(argv: list[str]) -> argparse.Namespace:
    repo = Path(__file__).resolve().parents[1]
    default_target = Path(os.environ.get("CARGO_TARGET_DIR", repo / "target"))
    parser = argparse.ArgumentParser(
        description="Run a bounded scalar, batched, and Blob LegoFS fabric comparison."
    )
    parser.add_argument(
        "--artifact-dir",
        type=Path,
        default=Path(
            os.environ.get(
                "LEGOFS_FABRIC_ARTIFACT_DIR",
                os.environ.get("BADFS_FABRIC_ARTIFACT_DIR", default_target / "release"),
            )
        ),
        help="directory containing legofs-server and legofs-bench",
    )
    parser.add_argument("--run-root", type=Path, required=True)
    parser.add_argument("--result-file", type=Path)
    parser.add_argument("--server-port", type=int, default=34569)
    parser.add_argument("--staging-numa-node", type=int)
    parser.add_argument("--server-numa-node", type=int)
    parser.add_argument("--client-numa-node", type=int)
    return parser.parse_args(argv)


def _numa_placement_from_args(args: argparse.Namespace) -> NumaPlacement | None:
    values = (
        args.staging_numa_node,
        args.server_numa_node,
        args.client_numa_node,
    )
    if all(value is None for value in values):
        return None
    if any(value is None for value in values):
        raise RunnerError(
            "--staging-numa-node, --server-numa-node, and --client-numa-node "
            "must all be provided"
        )
    if any(value < 0 for value in values):
        raise RunnerError("NUMA node IDs must be non-negative")
    return NumaPlacement(
        staging_node=args.staging_numa_node,
        server_node=args.server_numa_node,
        client_node=args.client_numa_node,
    )


def _validate_numa_environment(
    run_root: Path, placement: NumaPlacement
) -> NumaRuntime:
    if not sys.platform.startswith("linux"):
        raise RunnerError("NUMA mode requires Linux")
    numactl_path = shutil.which("numactl")
    if numactl_path is None:
        raise RunnerError("NUMA mode requires numactl")
    try:
        mountinfo = Path("/proc/self/mountinfo").read_text(
            encoding="ascii", errors="replace"
        )
        online = Path("/sys/devices/system/node/online").read_text(
            encoding="ascii"
        )
        status = Path("/proc/self/status").read_text(
            encoding="ascii", errors="replace"
        )
        cpu_lists = {
            node: (
                Path(f"/sys/devices/system/node/node{node}/cpulist")
                .read_text(encoding="ascii")
                .strip()
            )
            for node in set(placement)
        }
    except OSError as error:
        raise RunnerError(f"cannot inspect NUMA environment: {error}") from error
    filesystem = _require_tmpfs(run_root, mountinfo)
    _validate_numa_nodes(placement, online, status, cpu_lists)
    return NumaRuntime(
        placement=placement,
        filesystem=filesystem,
        numactl=Path(numactl_path).resolve(),
    )


def _validate_arguments(
    args: argparse.Namespace,
) -> tuple[Path, Path, Path, Path | None, NumaRuntime | None]:
    artifact_dir = args.artifact_dir.expanduser().resolve()
    server_binary = artifact_dir / "legofs-server"
    bench_binary = artifact_dir / "legofs-bench"
    for binary in (server_binary, bench_binary):
        if not binary.is_file() or not os.access(binary, os.X_OK):
            raise RunnerError(f"missing executable: {binary}")
    if not 1024 <= args.server_port <= 65535:
        raise RunnerError("server port must be between 1024 and 65535")
    run_root = _validated_run_root(args.run_root)
    result_file = None
    if args.result_file is not None:
        if not args.result_file.is_absolute():
            raise RunnerError("result file must be an absolute path")
        result_file = args.result_file.resolve(strict=False)
        if result_file.exists() or result_file.is_symlink():
            raise RunnerError(f"result file already exists: {result_file}")
        if not result_file.parent.is_dir():
            raise RunnerError(f"result-file parent does not exist: {result_file.parent}")
        try:
            result_file.relative_to(run_root)
        except ValueError:
            pass
        else:
            raise RunnerError("result file must be outside the removable run root")
    placement = _numa_placement_from_args(args)
    numa_runtime = (
        _validate_numa_environment(run_root, placement)
        if placement is not None
        else None
    )
    return run_root, server_binary, bench_binary, result_file, numa_runtime


def _emit_result(result: dict[str, Any], result_file: Path | None) -> None:
    encoded = json.dumps(result, indent=2, sort_keys=False) + "\n"
    if result_file is not None:
        with result_file.open("x", encoding="ascii") as output:
            output.write(encoded)
    sys.stdout.write(encoded)


def main(argv: list[str] | None = None) -> int:
    args = _parse_arguments(sys.argv[1:] if argv is None else argv)
    owner: OwnedRunRoot | None = None
    result_file: Path | None = None
    modes: dict[str, dict[str, Any]] = {}
    cleanup = {"run_root_removed": False}
    error_message: str | None = None
    server_binary: Path | None = None
    bench_binary: Path | None = None
    try:
        (
            run_root,
            server_binary,
            bench_binary,
            result_file,
            numa_runtime,
        ) = _validate_arguments(args)
        owner = OwnedRunRoot.create(run_root)
        address = f"127.0.0.1:{args.server_port}"
        for mode in MODE_NAMES:
            print(f"fabric_microbench mode={mode} status=running", file=sys.stderr)
            modes[mode] = run_mode(
                mode,
                owner.path,
                server_binary,
                bench_binary,
                address,
                numa_runtime,
            )
        comparison = validate_results(modes)
    except (RunnerError, OSError, subprocess.SubprocessError) as error:
        error_message = str(error)
        comparison = None
    finally:
        if owner is not None:
            try:
                remove_owned_run_root(owner.path, owner.token)
                cleanup["run_root_removed"] = True
            except RunnerError as cleanup_error:
                if error_message:
                    error_message += f"; cleanup failed: {cleanup_error}"
                else:
                    error_message = f"cleanup failed: {cleanup_error}"

    result: dict[str, Any] = {
        "schema_version": 1,
        "status": "FAIL" if error_message else "PASS",
        "limits": {
            "file_size_bytes": FILE_SIZE_BYTES,
            "application_call_bytes": APPLICATION_CALL_BYTES,
            "staging_region_bytes": STAGING_REGION_BYTES,
            "staging_slot_bytes": STAGING_SLOT_BYTES,
            "iterations": ITERATIONS,
            "workers": WORKERS,
            "mode_timeout_seconds": MODE_TIMEOUT_SECONDS,
        },
        "artifacts": {
            "legofs_server": str(server_binary) if server_binary else None,
            "legofs_server_sha256": _sha256_file(server_binary) if server_binary else None,
            "legofs_bench": str(bench_binary) if bench_binary else None,
            "legofs_bench_sha256": _sha256_file(bench_binary) if bench_binary else None,
        },
        "modes": modes,
        "comparison": comparison,
        "cleanup": cleanup,
        "io500_ran": False,
    }
    if error_message:
        result["error"] = error_message
    try:
        _emit_result(result, result_file)
    except OSError as error:
        print(f"failed to write result: {error}", file=sys.stderr)
        return 1
    if error_message:
        print(f"fabric_microbench=FAIL reason={error_message}", file=sys.stderr)
        return 1
    print("fabric_microbench=PASS io500_ran=no", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
