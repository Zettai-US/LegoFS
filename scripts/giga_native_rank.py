#!/usr/bin/env python3
"""Assign one native MPI rank to one physical CPU and CXL client endpoint."""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time


RANK_KEYS = ("OMPI_COMM_WORLD_RANK", "PMI_RANK", "PMIX_RANK")
DECIMAL = re.compile(r"[0-9]+")


class RankLaunchError(RuntimeError):
    """The MPI rank or requested native placement is unsafe or ambiguous."""


def _decimal(value: str, label: str) -> int:
    if DECIMAL.fullmatch(value) is None:
        raise RankLaunchError(f"{label} must be a nonnegative decimal integer")
    return int(value, 10)


def resolve_rank(environment: Mapping[str, str]) -> int:
    """Return the unique rank advertised by supported MPI implementations."""

    ranks = []
    for key in RANK_KEYS:
        value = environment.get(key, "")
        if value != "":
            ranks.append(_decimal(value, key))
    if not ranks:
        raise RankLaunchError(
            "MPI rank identity is missing; expected one of " + ", ".join(RANK_KEYS)
        )
    if len(set(ranks)) != 1:
        raise RankLaunchError("MPI rank identity is inconsistent across environments")
    return ranks[0]


def parse_cpu_map(value: str) -> tuple[int, ...]:
    """Parse an ordered, duplicate-free comma-separated physical CPU map."""

    fields = value.split(",")
    if not fields or any(DECIMAL.fullmatch(field) is None for field in fields):
        raise RankLaunchError(
            "client CPU map must contain comma-separated nonnegative decimals"
        )
    cpus = tuple(int(field, 10) for field in fields)
    if len(set(cpus)) != len(cpus):
        raise RankLaunchError("client CPU map contains duplicate physical CPUs")
    return cpus


def build_rank_exec(
    rank: int,
    cpus: tuple[int, ...],
    memory_node: int,
    endpoint_base: int,
    numactl: str,
    command: list[str],
) -> tuple[list[str], dict[str, str]]:
    """Build the fail-closed numactl command and per-rank client environment."""

    if (
        rank < 0
        or rank >= len(cpus)
        or memory_node < 0
        or endpoint_base < 0
        or not numactl
        or not command
        or not command[0]
        or any(cpu < 0 for cpu in cpus)
        or len(set(cpus)) != len(cpus)
    ):
        raise RankLaunchError("rank placement is invalid or out of range")
    environment = dict(os.environ)
    environment["LEGOFS_CLIENT_ENDPOINT_ID"] = str(endpoint_base + rank)
    arguments = [
        numactl,
        f"--physcpubind={cpus[rank]}",
        f"--membind={memory_node}",
        "--",
        *command,
    ]
    return arguments, environment


def argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Bind one MPI rank to its physical CPU and CXL endpoint"
    )
    parser.add_argument("--client-cpus", required=True)
    parser.add_argument("--memory-node", required=True, type=int)
    parser.add_argument("--endpoint-base", default=0, type=int)
    parser.add_argument("--numactl", default="/usr/bin/numactl")
    parser.add_argument("--placement-dir")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    return parser


def current_allowed_cpus() -> set[int]:
    try:
        return set(os.sched_getaffinity(0))
    except (AttributeError, OSError) as error:
        raise RankLaunchError(f"cannot read bound CPU affinity: {error}") from error


def cpu_llc_id(cpu: int) -> int:
    path = Path(f"/sys/devices/system/cpu/cpu{cpu}/cache/index3/id")
    try:
        value = path.read_text(encoding="ascii").strip()
        llc_id = _decimal(value, f"CPU {cpu} LLC ID")
    except OSError as error:
        raise RankLaunchError(f"cannot read CPU {cpu} LLC ID: {error}") from error
    return llc_id


def _write_json_exclusive(path: Path, record: dict[str, object]) -> None:
    descriptor = None
    try:
        descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        payload = (json.dumps(record, sort_keys=True) + "\n").encode("utf-8")
        written = 0
        while written < len(payload):
            count = os.write(descriptor, payload[written:])
            if count <= 0:
                raise OSError("short write while recording rank placement")
            written += count
        os.fsync(descriptor)
    except OSError as error:
        raise RankLaunchError(f"cannot write placement record {path}: {error}") from error
    finally:
        if descriptor is not None:
            os.close(descriptor)


def _replace_owned_json(path: Path, record: dict[str, object]) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    _write_json_exclusive(temporary, record)
    try:
        os.replace(temporary, path)
    except OSError as error:
        raise RankLaunchError(f"cannot finalize placement record {path}: {error}") from error


def record_bound_main(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(description="Record a bound MPI rank execution")
    parser.add_argument("--record-bound-placement", required=True)
    parser.add_argument("--rank", required=True, type=int)
    parser.add_argument("--requested-cpu", required=True, type=int)
    parser.add_argument("--memory-node", required=True, type=int)
    parser.add_argument("--endpoint", required=True, type=int)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    command = list(args.command)
    if command and command[0] == "--":
        command.pop(0)
    if not command or command[0] == "":
        raise RankLaunchError("bound rank command is empty")
    if resolve_rank(os.environ) != args.rank:
        raise RankLaunchError("bound placement rank differs from MPI environment")
    if os.environ.get("LEGOFS_CLIENT_ENDPOINT_ID") != str(args.endpoint):
        raise RankLaunchError("bound placement endpoint differs from client environment")
    allowed_cpus = current_allowed_cpus()
    if allowed_cpus != {args.requested_cpu}:
        raise RankLaunchError(
            f"rank {args.rank} affinity {sorted(allowed_cpus)} differs from CPU {args.requested_cpu}"
        )
    directory = Path(args.record_bound_placement).resolve(strict=True)
    if not directory.is_dir() or directory.is_symlink():
        raise RankLaunchError("placement directory must be a real existing directory")
    output = directory / f"rank-{args.rank}.json"
    record: dict[str, object] = {
        "schema_version": "legofs.giga-rank-placement.v1",
        "role": f"client{args.rank}",
        "rank": args.rank,
        "pid": os.getpid(),
        "requested_cpu": args.requested_cpu,
        "allowed_cpus": sorted(allowed_cpus),
        "llc_id": cpu_llc_id(args.requested_cpu),
        "memory_node": args.memory_node,
        "endpoint": args.endpoint,
        "begin_ns": time.monotonic_ns(),
        "end_ns": None,
        "rc": None,
    }
    _write_json_exclusive(output, record)
    completed = subprocess.run(command, env=dict(os.environ), check=False)
    record["end_ns"] = time.monotonic_ns()
    record["rc"] = completed.returncode
    _replace_owned_json(output, record)
    return completed.returncode


def main(argv: Sequence[str] | None = None) -> int:
    raw_arguments = list(sys.argv[1:] if argv is None else argv)
    if raw_arguments and raw_arguments[0] == "--record-bound-placement":
        return record_bound_main(raw_arguments)
    args = argument_parser().parse_args(raw_arguments)
    command = list(args.command)
    if command and command[0] == "--":
        command.pop(0)
    rank = resolve_rank(os.environ)
    cpus = parse_cpu_map(args.client_cpus)
    endpoint = args.endpoint_base + rank
    if args.placement_dir is not None:
        directory = Path(args.placement_dir).resolve(strict=True)
        if not directory.is_dir() or directory.is_symlink():
            raise RankLaunchError("placement directory must be a real existing directory")
        command = [
            sys.executable,
            str(Path(__file__).resolve()),
            "--record-bound-placement",
            str(directory),
            "--rank",
            str(rank),
            "--requested-cpu",
            str(cpus[rank] if 0 <= rank < len(cpus) else -1),
            "--memory-node",
            str(args.memory_node),
            "--endpoint",
            str(endpoint),
            "--",
            *command,
        ]
    arguments, environment = build_rank_exec(
        rank,
        cpus,
        args.memory_node,
        args.endpoint_base,
        args.numactl,
        command,
    )
    os.execvpe(arguments[0], arguments, environment)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except RankLaunchError as error:
        raise SystemExit(f"giga-native-rank: {error}") from error
