#!/usr/bin/env python3
"""Run one bounded IO500 workload through the explicit lifecycle POSIX route."""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import configparser
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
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
EXTENT_PAGE_BYTES = 4096
EXTENT_DESCRIPTOR_BYTES = 32
POOL_SUPERBLOCK_BYTES = 4096
LIFECYCLE_MAX_EXTENTS = 2048
POOL_DATA_BYTES = LIFECYCLE_MAX_EXTENTS * MIB
POOL_DESCRIPTOR_COUNT = POOL_DATA_BYTES // EXTENT_PAGE_BYTES
POOL_HEADER_BYTES = (
    (
        POOL_SUPERBLOCK_BYTES
        + POOL_DESCRIPTOR_COUNT * EXTENT_DESCRIPTOR_BYTES
        + EXTENT_PAGE_BYTES
        - 1
    )
    // EXTENT_PAGE_BYTES
) * EXTENT_PAGE_BYTES
POOL_BYTES = POOL_HEADER_BYTES + POOL_DATA_BYTES
CONFIG_SOURCE = Path(__file__).with_name("lifecycle-io500-bounded.ini")
DIRECTORY_SMOKE_SOURCE = Path(__file__).with_name("posix_directory_smoke.py")
CONFIG_SOURCE_SHA256 = "3d1dfca10ecc1dc87d995095ebdd7d565941f1bce24fe737b328d9481e6740b8"
IO500_VERSION = "io500-isc26_v2"
RUN_SCHEMA = "badfs.lifecycle.io500-run.v1"
OWNERSHIP_SCHEMA = "badfs.lifecycle.io500-ownership.v1"
INSPECTION_PREFIX = "badfs_lifecycle_inspection "
EXPECTED_TASKS = (
    "ior-easy-write",
    "mdtest-easy-write",
    "ior-hard-write",
    "mdtest-hard-write",
    "find",
    "ior-easy-read",
    "mdtest-easy-stat",
    "ior-hard-read",
    "mdtest-hard-stat",
    "mdtest-easy-delete",
    "mdtest-hard-read",
    "mdtest-hard-delete",
    "ior-rnd4K-easy-read",
)
REQUIRED_TRACE_EVENTS = (
    "reserve",
    "prepare",
    "grant_direct",
    "persist",
    "commit",
    "publish",
    "read",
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
    r"intercept disabled|client init failed|forwarded to kernel",
    re.IGNORECASE,
)
RAS_PATTERN = re.compile(
    r"mce|machine check|edac|ecc (?:error|event)|poison|memory failure|"
    r"hardware error|aer:.*(?:error|fatal)|cxl.*(?:error|fail|poison)|"
    r"oom-kill|out of memory",
    re.IGNORECASE,
)


class RunnerError(RuntimeError):
    pass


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
    source_archive: Path
    config_source: Path
    directory_smoke: Path
    placement_verifier: Path | None
    numactl: Path | None


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(MIB), b""):
            digest.update(chunk)
    return digest.hexdigest()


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
    expected_arch = "riscv64" if args.claim == "native-riscv64-file-backed" else "x86_64"
    if snapshot["architecture"] != expected_arch:
        raise RunnerError(
            f"host architecture {snapshot['architecture']} does not match {expected_arch}"
        )
    if int(snapshot["run_disk"]["free"]) < POOL_BYTES + 512 * MIB:
        raise RunnerError("run filesystem lacks the bounded pool safety margin")
    if int(snapshot["allowed_root_disk"]["free"]) < 512 * MIB:
        raise RunnerError("bundle filesystem lacks the result safety margin")
    if args.claim != "cxl-numa-samehost":
        return
    if snapshot["run_filesystem"]["filesystem"] != "tmpfs":
        raise RunnerError("CXL-NUMA run root must be on tmpfs")
    if snapshot["cxl_mem0_ram_size"] != "0x8000000000":
        raise RunnerError("mem0 is not the expected 512 GiB volatile CXL RAM")
    if snapshot["cxl_mem0_pmem_size"] != "0x0":
        raise RunnerError("mem0 unexpectedly exposes persistent capacity")
    if args.memory_node != 4 or args.wrong_node != 0:
        raise RunnerError("CXL-NUMA claim requires memory node 4 and node 0 control")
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
    cxl_cpus = read_optional(Path(f"/sys/devices/system/node/node{args.memory_node}/cpulist"))
    if cxl_cpus not in (None, ""):
        raise RunnerError("CXL memory node 4 unexpectedly contains CPUs")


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
    digest = sha256_file(path)
    if digest != CONFIG_SOURCE_SHA256:
        raise RunnerError(
            f"bounded IO500 config hash {digest} differs from {CONFIG_SOURCE_SHA256}"
        )
    config = config_parser(path)
    if config.get("debug", "stonewall-time", fallback=None) != "1":
        raise RunnerError("bounded IO500 config must use the fixed one-second stonewall")
    if config.get("ior-easy", "blockSize", fallback=None) != "64m":
        raise RunnerError("bounded IO500 easy block size changed")
    if config.get("ior-hard", "segmentCount", fallback=None) != "256":
        raise RunnerError("bounded IO500 hard segment count changed")
    if config.get("mdtest-easy", "n", fallback=None) != "64":
        raise RunnerError("bounded IO500 easy metadata count changed")
    if config.get("mdtest-hard", "n", fallback=None) != "32":
        raise RunnerError("bounded IO500 hard metadata count changed")
    for task in EXPECTED_TASKS:
        if not config.has_section(task) or not config.has_option(task, "run"):
            raise RunnerError(f"required IO500 task lacks an explicit run setting: {task}")
        if not config.getboolean(task, "run"):
            raise RunnerError(f"required IO500 task is disabled: {task}")
    return {"path": str(path), "sha256": digest, "tasks": list(EXPECTED_TASKS)}


def render_effective_config(source: Path, output: Path, datadir: Path, resultdir: Path) -> None:
    config = config_parser(source)
    config["global"]["datadir"] = str(datadir)
    config["global"]["resultdir"] = str(resultdir)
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
    if args.claim == "cxl-numa-samehost":
        if args.placement_verifier is None:
            raise RunnerError("CXL-NUMA run requires --placement-verifier")
        placement = resolve_file(
            args.placement_verifier, "lifecycle placement verifier", executable=False
        )
        numactl = resolve_file(args.numactl, "numactl", executable=True)
    elif any(value is not None for value in (args.cpu_node, args.memory_node, args.wrong_node)):
        raise RunnerError("native RISC-V run must not set NUMA node options")

    return RuntimePaths(
        allowed_root=allowed,
        run_root=run,
        bundle=bundle,
        server=resolve_file(args.server_bin, "BadFS server", executable=True),
        intercept=resolve_file(args.intercept_so, "BadFS intercept", executable=False),
        inspector=resolve_file(args.inspector_bin, "lifecycle inspector", executable=True),
        io500=resolve_file(args.io500_bin, "IO500", executable=True),
        verifier=resolve_file(args.io500_verify, "IO500 verifier", executable=True),
        mpirun=resolve_file(args.mpirun, "mpirun", executable=True),
        env=resolve_file("/usr/bin/env", "environment launcher", executable=True),
        strings=resolve_file(strings_command, "binary string reader", executable=True),
        source_archive=resolve_file(args.source_archive, "source archive", executable=False),
        config_source=config_source,
        directory_smoke=resolve_file(
            str(DIRECTORY_SMOKE_SOURCE), "POSIX directory smoke", executable=False
        ),
        placement_verifier=placement,
        numactl=numactl,
    )


def preflight(args: argparse.Namespace, paths: RuntimePaths) -> dict[str, Any]:
    if not re.fullmatch(r"[0-9a-f]{7,64}", args.source_commit):
        raise RunnerError("--source-commit is not a hexadecimal commit identity")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", args.run_id):
        raise RunnerError("--run-id contains unsupported characters")
    if not 1024 <= args.server_port <= 65535:
        raise RunnerError("--server-port must be between 1024 and 65535")
    if not port_is_free(args.server_port):
        raise RunnerError(f"server port is already in use: {args.server_port}")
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
        ("source_archive", paths.source_archive),
        ("posix_directory_smoke", paths.directory_smoke),
    ):
        artifacts[name] = {
            "path": str(path),
            "sha256": sha256_file(path),
            "file": required_command(["file", str(path)])["stdout"].strip(),
        }
    mpi_version = required_command([str(paths.mpirun), "--version"], timeout=60)
    io500_version = require_embedded_version(paths.strings, paths.io500)
    verifier_version = require_embedded_version(paths.strings, paths.verifier)
    require_matching_io500_identities(io500_version, verifier_version)
    return {
        "schema_version": RUN_SCHEMA,
        "verdict": "accepted",
        "claim": args.claim,
        "run_id": args.run_id,
        "source_commit": args.source_commit,
        "rank_scope": {"mpi_ranks": 2, "physical_hosts": 1},
        "pool": {
            "max_extents": LIFECYCLE_MAX_EXTENTS,
            "data_bytes": POOL_DATA_BYTES,
            "header_bytes": POOL_HEADER_BYTES,
            "file_bytes": POOL_BYTES,
        },
        "host": snapshot,
        "artifacts": artifacts,
        "versions": {
            "io500": io500_version,
            "verifier": verifier_version,
            "mpi": mpi_version["stdout"].splitlines()[:20],
        },
        "config": validate_config_source(paths.config_source),
    }


def clean_subprocess_env() -> dict[str, str]:
    blocked = {"LD_PRELOAD", "RUST_LOG"}
    return {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("BADFS_") and key not in blocked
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


def server_environment(
    args: argparse.Namespace,
    paths: RuntimePaths,
    *,
    data_dir: Path,
    pool: Path,
    trace: Path,
    region_id: str,
) -> dict[str, str]:
    environment = clean_subprocess_env()
    environment.update(
        {
            "BADFS_BACKEND": "memory",
            "BADFS_DATA_DIR": str(data_dir),
            "BADFS_WAL": "1",
            "BADFS_DISABLE_WAL": "0",
            "BADFS_SNAPSHOT_EVERY": "1000000000",
            "BADFS_SERVER_ADDR": f"127.0.0.1:{args.server_port}",
            "BADFS_FABRIC_REGION_ID": region_id,
            "BADFS_FABRIC_STAGED_IO": "0",
            "BADFS_TRUSTED_DIRECT_FINAL": "0",
            "BADFS_LIFECYCLE_BLOB": "1",
            "BADFS_LIFECYCLE_DIRECT_FINAL": "1",
            "BADFS_LIFECYCLE_DEVICE": str(pool),
            "BADFS_LIFECYCLE_POOL_SIZE": str(POOL_BYTES),
            "BADFS_LIFECYCLE_MAX_EXTENTS": str(LIFECYCLE_MAX_EXTENTS),
            "BADFS_LIFECYCLE_FAILPOINTS": "0",
            "BADFS_LIFECYCLE_TRACE": str(trace),
            "BADFS_LIFECYCLE_RUN_ID": args.run_id,
            "BADFS_ROOT_UID": str(os.geteuid()),
            "BADFS_ROOT_GID": str(os.getegid()),
            "BADFS_ROOT_MODE": "0755",
            "RUST_LOG": "warn,tarpc=error",
        }
    )
    return environment


def client_environment(
    args: argparse.Namespace,
    paths: RuntimePaths,
    *,
    base_path: Path,
    pool: Path,
    region_id: str,
    posix_trace_dir: Path | None,
) -> dict[str, str]:
    environment = clean_subprocess_env()
    environment.update(
        {
            "BADFS_SERVERS": f"127.0.0.1:{args.server_port}",
            "BADFS_BASE_PATH": str(base_path),
            "BADFS_DISTRIBUTOR": "consistent",
            "BADFS_FSYNC_ON_CLOSE": "1",
            "BADFS_TRACK_OPEN_SET": "0",
            "BADFS_POSIX_DATA_PATH": "lifecycle",
            "BADFS_FABRIC_REGION_ID": region_id,
            "BADFS_FABRIC_STAGED_IO": "0",
            "BADFS_TRUSTED_DIRECT_FINAL": "0",
            "BADFS_DISABLE_FABRIC_MMAP": "0",
            "BADFS_LIFECYCLE_DIRECT_FINAL": "1",
            "BADFS_LIFECYCLE_DEVICE": str(pool),
            "RUST_LOG": "warn,tarpc=error",
        }
    )
    if posix_trace_dir is not None:
        environment["BADFS_POSIX_TRACE_DIR"] = str(posix_trace_dir)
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
            raise RunnerError(f"BadFS server exited during startup rc={process.returncode}")
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.settimeout(0.2)
            if probe.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.1)
    raise RunnerError(f"BadFS server did not listen on port {port}")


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
    inspect_env["BADFS_BENCH_MODE"] = "inspect"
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
    command = [
        *numa_prefix(args, paths),
        sys.executable,
        str(paths.directory_smoke),
        str(base_path),
    ]
    smoke_environment = dict(environment)
    smoke_environment.pop("BADFS_POSIX_TRACE_DIR", None)
    smoke_environment["LD_PRELOAD"] = str(paths.intercept)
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
        record.get("schema_version") != "badfs.posix.directory-smoke.v1"
        or record.get("entry") != "payload.bin"
        or record.get("size") != 0
        or record.get("cleaned") is not True
    ):
        raise RunnerError(f"unexpected POSIX directory smoke record: {record}")
    return {"command": command, "record": record}


def parse_inspection(output: str) -> dict[str, Any]:
    lines = [line for line in output.splitlines() if line.startswith(INSPECTION_PREFIX)]
    if len(lines) != 1:
        raise RunnerError(f"expected one lifecycle inspection record, found {len(lines)}")
    try:
        record = json.loads(lines[0][len(INSPECTION_PREFIX) :])
    except json.JSONDecodeError as error:
        raise RunnerError(f"invalid lifecycle inspection JSON: {error}") from error
    if record.get("schema_version") != "badfs.lifecycle.inspection.v1":
        raise RunnerError("unexpected lifecycle inspection schema")
    if record.get("server") != 0:
        raise RunnerError("bounded lifecycle workload requires exactly server 0")
    if not isinstance(record.get("fabric"), dict) or not isinstance(record.get("audit"), dict):
        raise RunnerError("lifecycle inspection lacks fabric or audit data")
    return record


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
        "quarantined_extents",
        "reusable_extents",
        "backend_live_extents",
    ):
        if counter_value(audit, key) != 0:
            raise RunnerError(f"fresh lifecycle namespace is not empty: {key}")
    if audit.get("extent_states") != {}:
        raise RunnerError("fresh lifecycle namespace already contains extents")


def validate_final_inspection(record: dict[str, Any]) -> dict[str, Any]:
    fabric = record["fabric"]
    audit = record["audit"]
    for key in LEGACY_COUNTERS:
        if counter_value(fabric, key) != 0:
            raise RunnerError(f"lifecycle route used a legacy data RPC: {key}")
    if counter_value(fabric, "trusted_direct_write_ops") <= 0:
        raise RunnerError("lifecycle route recorded no direct candidate writes")
    if counter_value(fabric, "trusted_direct_write_bytes") <= 0:
        raise RunnerError("lifecycle route recorded no direct candidate bytes")
    if counter_value(fabric, "blob_read_ops") <= 0 or counter_value(fabric, "blob_read_bytes") <= 0:
        raise RunnerError("lifecycle route recorded no published Blob reads")
    for key in (
        "staged_read_ops",
        "staged_write_ops",
        "trusted_direct_read_ops",
    ):
        if counter_value(fabric, key) != 0:
            raise RunnerError(f"lifecycle workload used an unintended data path: {key}")
    for key in ("pending_operations", "quarantined_extents", "reusable_extents"):
        if counter_value(audit, key) != 0:
            raise RunnerError(f"final lifecycle audit is not quiescent: {key}")
    live = counter_value(audit, "backend_live_extents")
    if live <= 0 or live > LIFECYCLE_MAX_EXTENTS:
        raise RunnerError("final lifecycle extent count is outside the bounded pool")
    states = audit.get("extent_states")
    if not isinstance(states, dict) or len(states) != live:
        raise RunnerError("lifecycle extent-state count disagrees with backend live extents")
    unsafe = {
        str(extent): state
        for extent, state in states.items()
        if state not in ("published", "retired")
    }
    if unsafe:
        raise RunnerError(f"final lifecycle audit contains unsafe extent states: {unsafe}")
    return {"fabric": fabric, "audit": audit}


def decode_pool_header(prefix: bytes, file_size: int) -> dict[str, int]:
    if len(prefix) < 72:
        raise RunnerError("lifecycle pool header is truncated")
    magic, version = struct.unpack_from("<II", prefix, 0)
    page_size, descriptor_size = struct.unpack_from("<II", prefix, 16)
    descriptor_count = struct.unpack_from("<Q", prefix, 24)[0]
    header_bytes = struct.unpack_from("<Q", prefix, 32)[0]
    data_bytes = struct.unpack_from("<Q", prefix, 40)[0]
    next_descriptor = struct.unpack_from("<Q", prefix, 48)[0]
    allocated_pages = struct.unpack_from("<Q", prefix, 56)[0]
    live_extents = struct.unpack_from("<Q", prefix, 64)[0]
    expected = {
        "magic": 0xBADF5C01,
        "version": 2,
        "page_size": EXTENT_PAGE_BYTES,
        "descriptor_size": EXTENT_DESCRIPTOR_BYTES,
        "descriptor_count": POOL_DESCRIPTOR_COUNT,
        "header_bytes": POOL_HEADER_BYTES,
        "data_bytes": POOL_DATA_BYTES,
        "file_size": POOL_BYTES,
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
    }
    if actual != expected:
        raise RunnerError(f"lifecycle pool geometry changed: {actual} != {expected}")
    return {
        **actual,
        "next_descriptor": next_descriptor,
        "allocated_pages": allocated_pages,
        "live_extents": live_extents,
    }


def pool_snapshot(path: Path) -> dict[str, int]:
    if not path.is_file() or path.is_symlink():
        raise RunnerError(f"lifecycle pool is not a regular file: {path}")
    with path.open("rb", buffering=0) as source:
        prefix = source.read(72)
    return decode_pool_header(prefix, path.stat().st_size)


def parse_trace(path: Path, run_id: str) -> dict[str, Any]:
    events: list[dict[str, Any]] = []
    for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        try:
            event = json.loads(line)
        except json.JSONDecodeError as error:
            raise RunnerError(f"invalid lifecycle trace line {line_number}: {error}") from error
        if event.get("schema_version") != "badfs.lifecycle.v1":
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

        cursor = advance("reserve")
        cursor = advance("prepare")
        store_index = advance("store", ("store", "store_direct"))
        if names[store_index] == "store_direct":
            grants = [
                index
                for index, name in enumerate(names)
                if name == "grant_direct" and cursor < index < store_index
            ]
            if not grants:
                raise RunnerError(
                    f"published lifecycle operation {op_id} lacks an ordered direct grant"
                )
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
        "sha256": sha256_file(path),
    }


def parse_posix_summaries(directory: Path) -> dict[str, Any]:
    files = sorted(directory.glob("posix-path-*.json"))
    if len(files) < 2:
        raise RunnerError(f"expected POSIX summaries for two MPI ranks, found {len(files)}")
    aggregate: Counter[str] = Counter()
    rank_aggregates: dict[int, Counter[str]] = {0: Counter(), 1: Counter()}
    active_file_counts: Counter[int] = Counter()
    identities: set[tuple[int, int]] = set()
    ranks: set[int] = set()
    records = []
    required_keys = {
        "open_ops",
        "read_ops",
        "read_bytes",
        "write_ops",
        "write_bytes",
        "sync_ops",
        "close_ops",
        "rename_ops",
        "truncate_ops",
        "unlink_ops",
    }
    for path in files:
        record = read_json(path)
        if record.get("schema_version") != "badfs.posix.path-summary.v1":
            raise RunnerError(f"unexpected POSIX summary schema: {path}")
        pid = record.get("pid")
        owner = record.get("owner")
        mpi_rank = record.get("mpi_rank")
        if not isinstance(pid, int) or not isinstance(owner, int):
            raise RunnerError(f"invalid POSIX summary identity: {path}")
        if not isinstance(mpi_rank, int) or mpi_rank not in (0, 1):
            raise RunnerError(f"invalid POSIX summary MPI rank: {path}")
        if (pid, owner) in identities:
            raise RunnerError("duplicate POSIX summary identity")
        identities.add((pid, owner))
        ranks.add(mpi_rank)
        stats = record.get("stats")
        if not isinstance(stats, dict) or set(stats) != required_keys:
            raise RunnerError(f"POSIX summary has an unexpected counter set: {path}")
        for key, value in stats.items():
            if not isinstance(value, int) or value < 0:
                raise RunnerError(f"invalid POSIX counter {key} in {path}")
            aggregate[key] += value
            rank_aggregates[mpi_rank][key] += value
        if any(stats.values()):
            active_file_counts[mpi_rank] += 1
        records.append(
            {
                "path": str(path),
                "pid": pid,
                "owner": owner,
                "mpi_rank": mpi_rank,
                "stats": stats,
            }
        )
    if ranks != {0, 1}:
        raise RunnerError(f"POSIX summaries do not cover MPI ranks 0 and 1: {sorted(ranks)}")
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
    for rank in (0, 1):
        if active_file_counts[rank] <= 0:
            raise RunnerError(f"MPI rank {rank} has no active POSIX summary")
        for key in activity_keys:
            if rank_aggregates[rank][key] <= 0:
                raise RunnerError(
                    f"MPI rank {rank} produced no intercepted POSIX activity for {key}"
                )
    return {
        "schema_version": "badfs.posix.path-aggregate.v1",
        "file_count": len(files),
        "active_file_count": sum(active_file_counts.values()),
        "mpi_ranks": sorted(ranks),
        "aggregate": dict(sorted(aggregate.items())),
        "rank_aggregates": [
            {
                "mpi_rank": rank,
                "file_count": sum(record["mpi_rank"] == rank for record in records),
                "active_file_count": active_file_counts[rank],
                "stats": dict(sorted(rank_aggregates[rank].items())),
            }
            for rank in (0, 1)
        ],
        "records": records,
    }


def parse_io500_result(path: Path) -> dict[str, Any]:
    text = path.read_text(encoding="utf-8", errors="replace")
    sections = re.findall(r"^\[([^]]+)\]\s*$", text, flags=re.MULTILINE)
    missing = [task for task in EXPECTED_TASKS if task not in sections]
    if missing:
        raise RunnerError(f"IO500 result lacks required tasks: {missing}")
    procs = re.search(r"^procs\s*=\s*(\d+)\s*$", text, flags=re.MULTILINE)
    if procs is None or int(procs.group(1)) != 2:
        raise RunnerError("IO500 result does not report exactly two MPI ranks")
    score = re.search(r"^SCORE\s*=\s*(.+)$", text, flags=re.MULTILINE)
    if score is None:
        raise RunnerError("IO500 result lacks the aggregate score record")
    return {
        "sections": sections,
        "expected_tasks": list(EXPECTED_TASKS),
        "score_record": score.group(1).strip(),
        "no_invalid": "INVALID" not in text,
        "sha256": sha256_file(path),
    }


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


def validate_workload_axes(io500_rc: int, result: dict[str, Any], verifier: dict[str, Any]) -> dict[str, Any]:
    axes = verifier_axes(result, verifier)
    if io500_rc != 0:
        raise RunnerError(f"IO500 exited with rc={io500_rc}")
    if axes["no_invalid"]:
        raise RunnerError("fixed semantic workload unexpectedly omitted INVALID")
    if axes["verify_clean"]:
        raise RunnerError("fixed semantic workload must not be reported as verifier-clean")
    if not axes["verify_hash_ok"] or not axes["expected_invalid_diagnosis"]:
        raise RunnerError("corrected verifier did not confirm the expected invalid package")
    return {
        "program_path": True,
        **axes,
        "rank_scope": {"mpi_ranks": 2, "physical_hosts": 1},
        "fair_comparison": False,
        "correctness_proof": False,
    }


def workload_rank_environment(environment: dict[str, str], intercept: Path) -> list[str]:
    rank_values = {
        key: value
        for key, value in environment.items()
        if key.startswith("BADFS_") or key in ("LD_LIBRARY_PATH", "RUST_LOG")
    }
    rank_values["LD_PRELOAD"] = str(intercept)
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


def run_io500(
    args: argparse.Namespace,
    paths: RuntimePaths,
    environment: dict[str, str],
    *,
    config: Path,
    workdir: Path,
    log: Path,
) -> tuple[int, list[str]]:
    rank_environment = workload_rank_environment(environment, paths.intercept)
    command = [
        str(paths.mpirun),
        "--oversubscribe",
        "--bind-to",
        "none",
        "--wdir",
        str(workdir),
        "-np",
        "2",
    ]
    if os.geteuid() == 0:
        command.append("--allow-run-as-root")
    command.extend(
        [
            *numa_prefix(args, paths),
            str(paths.env),
            *rank_environment,
            str(paths.io500),
            str(config),
        ]
    )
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
        try:
            rc = process.wait(timeout=args.timeout)
        except subprocess.TimeoutExpired as error:
            os.killpg(process.pid, signal.SIGTERM)
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait(timeout=10)
            raise RunnerError(f"IO500 timed out after {args.timeout}s") from error
    return rc, command


def run_placement(
    paths: RuntimePaths,
    pool: Path,
    expected_node: int,
    output: Path,
    min_data_pages: int,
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
        "--output",
        str(output),
    ]
    result = command_result(command, timeout=300)
    record = read_json(output) if output.is_file() else None
    return {"command": command, "rc": result["rc"], "record": record}


def copy_server_state(data_dir: Path, destination: Path, pool: Path) -> None:
    destination.mkdir()
    for source in sorted(data_dir.rglob("*")):
        if source == pool or source.is_dir():
            continue
        if source.is_symlink():
            raise RunnerError(f"unexpected symlink in server state: {source}")
        if source.stat().st_size > 64 * MIB:
            raise RunnerError(f"unexpectedly large server state file: {source}")
        target = destination / source.relative_to(data_dir)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)


def cleanup_owned_run(run_root: Path, token: str) -> dict[str, Any]:
    marker = run_root / ".badfs-lifecycle-io500-owned.json"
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


def write_sha256s(bundle: Path) -> None:
    lines = []
    for path in sorted(bundle.rglob("*")):
        if path.is_file() and path.name != "SHA256SUMS":
            lines.append(f"{sha256_file(path)}  {path.relative_to(bundle)}")
    sums = bundle / "SHA256SUMS"
    sums.write_text("\n".join(lines) + "\n", encoding="utf-8")
    for line in lines:
        expected, relative = line.split("  ", 1)
        if sha256_file(bundle / relative) != expected:
            raise RunnerError(f"bundle hash verification failed: {relative}")


def run_workload(args: argparse.Namespace, paths: RuntimePaths, preflight_record: dict[str, Any]) -> dict[str, Any]:
    token = uuid.uuid4().hex
    region_id = hashlib.sha256(args.run_id.encode("utf-8")).hexdigest()[:32]
    paths.bundle.mkdir(parents=True)
    paths.run_root.mkdir(mode=0o700)
    marker_record = {
        "schema_version": OWNERSHIP_SCHEMA,
        "token": token,
        "run_root": str(paths.run_root),
        "bundle": str(paths.bundle),
    }
    write_json(paths.run_root / ".badfs-lifecycle-io500-owned.json", marker_record)
    write_json(paths.bundle / "ownership.json", marker_record)
    write_json(paths.bundle / "preflight.json", preflight_record)

    server_dir = paths.run_root / "server"
    base_path = paths.run_root / "namespace"
    client_work = paths.run_root / "client-work"
    results = paths.bundle / "io500-results"
    posix_dir = paths.bundle / "posix-path-summaries"
    for directory in (server_dir, base_path / "io500", client_work, results, posix_dir):
        directory.mkdir(parents=True)
    pool = server_dir / "lifecycle.pool"
    trace = paths.bundle / "lifecycle-trace.jsonl"
    config_copy = paths.bundle / "config-source.ini"
    config_effective = paths.bundle / "config-effective.ini"
    shutil.copy2(paths.config_source, config_copy)
    render_effective_config(paths.config_source, config_effective, base_path / "io500", results)
    source_copy = paths.bundle / paths.source_archive.name
    shutil.copy2(paths.source_archive, source_copy)

    before_host = host_snapshot(paths.run_root.parent, paths.allowed_root)
    before_ras = ras_snapshot()
    write_json(paths.bundle / "host-before.json", before_host)
    write_json(paths.bundle / "ras-before.json", before_ras)

    server_env = server_environment(
        args,
        paths,
        data_dir=server_dir,
        pool=pool,
        trace=trace,
        region_id=region_id,
    )
    client_env = client_environment(
        args,
        paths,
        base_path=base_path,
        pool=pool,
        region_id=region_id,
        posix_trace_dir=posix_dir,
    )
    write_json(
        paths.bundle / "environment.json",
        {
            "server": {key: server_env[key] for key in sorted(server_env) if key.startswith("BADFS_")},
            "client": {key: client_env[key] for key in sorted(client_env) if key.startswith("BADFS_")},
            "region_id": region_id,
        },
    )

    server_log = paths.bundle / "server.log"
    io500_log = paths.bundle / "io500.log"
    server_process: subprocess.Popen[Any] | None = None
    cleanup: dict[str, Any] | None = None
    result: dict[str, Any] | None = None
    failure: Exception | None = None
    try:
        server_command = [*numa_prefix(args, paths), str(paths.server)]
        with server_log.open("wb", buffering=0) as output:
            server_process = subprocess.Popen(
                server_command,
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=subprocess.STDOUT,
                env=server_env,
                start_new_session=True,
            )
        wait_for_server(server_process, args.server_port)
        write_json(
            paths.bundle / "server-command.json",
            {"command": server_command, "pid": server_process.pid},
        )

        fresh = run_inspector(
            args, paths, client_env, paths.bundle / "inspection-before.log"
        )
        validate_fresh_inspection(fresh)
        directory_smoke = run_directory_smoke(
            args,
            paths,
            client_env,
            base_path,
            paths.bundle / "posix-directory-smoke.log",
        )
        pool_before = pool_snapshot(pool)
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
        if server_process.poll() is not None:
            raise RunnerError(f"BadFS server exited during IO500 rc={server_process.returncode}")
        final = run_inspector(
            args, paths, client_env, paths.bundle / "inspection-after.log"
        )
        semantic = validate_final_inspection(final)
        pool_after = pool_snapshot(pool)
        live = semantic["audit"]["backend_live_extents"]
        if pool_after["live_extents"] != live:
            raise RunnerError("pool live-extent count disagrees with lifecycle audit")
        if pool_after["allocated_pages"] != live * (MIB // EXTENT_PAGE_BYTES):
            raise RunnerError("pool allocated-page count disagrees with full lifecycle ranges")

        placement = None
        negative_placement = None
        if args.claim == "cxl-numa-samehost":
            placement = run_placement(
                paths,
                pool,
                args.memory_node,
                paths.bundle / "pool-placement.json",
                pool_after["allocated_pages"],
            )
            if (
                placement["rc"] != 0
                or not placement["record"]
                or not placement["record"].get("accepted")
            ):
                raise RunnerError("expected-node lifecycle pool placement was rejected")
            negative_placement = run_placement(
                paths,
                pool,
                args.wrong_node,
                paths.bundle / "pool-placement-negative.json",
                1,
            )
            if (
                negative_placement["rc"] != 2
                or not negative_placement["record"]
                or negative_placement["record"].get("accepted")
            ):
                raise RunnerError("wrong-node placement control did not reject with rc 2")

        trace_summary = parse_trace(trace, args.run_id)
        posix_summary = parse_posix_summaries(posix_dir)
        result_path = results / "result.txt"
        if not result_path.is_file():
            raise RunnerError("IO500 did not create result.txt")
        result_config = results / "config.ini"
        if not result_config.is_file():
            raise RunnerError("IO500 did not preserve its effective config.ini")
        io500_result = parse_io500_result(result_path)
        verifier_result = command_result(
            [str(paths.verifier), str(result_config), str(result_path), "1"],
            cwd=paths.io500.parent,
            timeout=300,
        )
        (paths.bundle / "io500-verify.log").write_text(
            verifier_result["stdout"] + verifier_result["stderr"], encoding="utf-8"
        )
        axes = validate_workload_axes(io500_rc, io500_result, verifier_result)
        io500_text = io500_log.read_text(encoding="utf-8", errors="replace")
        if CLIENT_ERROR_PATTERN.search(io500_text):
            raise RunnerError("IO500 log contains a client error signature")
        server_text = server_log.read_text(encoding="utf-8", errors="replace")
        if FATAL_SERVER_PATTERN.search(server_text):
            raise RunnerError("server log contains a fatal or wrong-path signature")

        server_stop = stop_owned_process(server_process)
        server_process = None
        if not server_stop["absent"] or not port_is_free(args.server_port):
            raise RunnerError("owned server or listener remains after stop")
        remaining_workloads = executable_users((paths.server, paths.io500))
        if remaining_workloads:
            raise RunnerError(f"workload processes remain after stop: {remaining_workloads}")
        copy_server_state(server_dir, paths.bundle / "server-state", pool)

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
        hardware_claim = (
            "native-riscv64 file-backed lifecycle workload"
            if args.claim == "native-riscv64-file-backed"
            else "same-host volatile CXL-NUMA lifecycle workload"
        )
        result = {
            "schema_version": RUN_SCHEMA,
            "verdict": "accepted",
            "claim": args.claim,
            "run_id": args.run_id,
            "source_commit": args.source_commit,
            "source_archive_sha256": sha256_file(source_copy),
            "config_source_sha256": sha256_file(config_copy),
            "config_effective_sha256": sha256_file(config_effective),
            "result_config_sha256": sha256_file(result_config),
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
            "pool_before": pool_before,
            "pool_after": pool_after,
            "placement": placement["record"] if placement else None,
            "negative_placement": (
                negative_placement["record"] if negative_placement else None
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
            "This is an expected-INVALID workload/program-path result, not an IO500 score.\n"
            "It does not prove full filesystem consistency, persistent CXL/DAX, cross-host "
            "shared access, hardware revoke, safe cross-owner reuse, or fair performance.\n"
        )
        (paths.bundle / "claim-boundary.txt").write_text(boundary, encoding="utf-8")
    except Exception as error:
        failure = error
    finally:
        if server_process is not None:
            stop_owned_process(server_process)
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
        write_sha256s(paths.bundle)
    if failure is not None:
        raise failure
    assert result is not None
    return result


def add_common_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--claim",
        choices=("native-riscv64-file-backed", "cxl-numa-samehost"),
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
    parser.add_argument("--source-archive", required=True)
    parser.add_argument("--source-commit", required=True)
    parser.add_argument("--config-source", default=str(CONFIG_SOURCE))
    parser.add_argument("--server-port", type=int, default=3345)
    parser.add_argument("--timeout", type=int, default=1800)
    parser.add_argument("--placement-verifier")
    parser.add_argument("--numactl", default="/usr/bin/numactl")
    parser.add_argument("--cpu-node", type=int)
    parser.add_argument("--memory-node", type=int)
    parser.add_argument("--wrong-node", type=int)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("preflight", "run"):
        child = commands.add_parser(name)
        add_common_arguments(child)
    args = parser.parse_args(argv)
    if args.timeout < 1:
        raise RunnerError("--timeout must be positive")
    if args.claim == "cxl-numa-samehost":
        for name in ("cpu_node", "memory_node", "wrong_node"):
            value = getattr(args, name)
            if value is None or value < 0:
                raise RunnerError(f"CXL-NUMA run requires non-negative --{name.replace('_', '-')}")
        if args.memory_node == args.wrong_node:
            raise RunnerError("--wrong-node must differ from --memory-node")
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
