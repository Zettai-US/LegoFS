#!/usr/bin/env python3
"""Native full-profile bring-up, not a scalability acceptance runner."""
import argparse
import configparser
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time

EXPECTED_PHASES = (
    "ior-easy-write", "ior-rnd4K-write", "mdtest-easy-write", "ior-rnd1MB-write",
    "mdworkbench-create", "find-easy", "ior-hard-write", "mdtest-hard-write", "find",
    "ior-rnd4K-read", "ior-rnd1MB-read", "find-hard", "mdworkbench-bench", "ior-easy-read",
    "mdtest-easy-stat", "ior-hard-read", "mdtest-hard-stat", "mdworkbench-delete",
    "mdtest-easy-delete", "mdtest-hard-read", "mdtest-hard-delete", "ior-rnd4K-easy-read",
)


def phase_results(text):
    rows = []
    for match in re.finditer(r"\[(?:RESULT| +)\]\s+(\S+)\s+([0-9.eE+-]+)\s+(\S+)\s+:\s+time\s+([0-9.eE+-]+)\s+seconds", text):
        name, value, unit, seconds = match.groups()
        if name in EXPECTED_PHASES:
            rows.append(dict(phase=name, value=float(value), unit=unit, seconds=float(seconds)))
    return rows


def digest(path):
    with open(path, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("formatter", "server", "preload", "io500", "profile", "library-dir", "output", "run-root"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--server-cpu", action="append", required=True)
    parser.add_argument("--client-cpu", action="append", required=True)
    parser.add_argument("--mpirun", default="mpirun")
    parser.add_argument("--server-workers", type=int, default=1)
    parser.add_argument("--cq-wait-mode", choices=("timer_sleep", "cooperative_yield"), default="timer_sleep")
    parser.add_argument("--authority-wait-mode", choices=("timer_sleep", "cooperative_yield"), default="timer_sleep")
    parser.add_argument("--general-extent-budget", type=int,
                        help="total general extent descriptors, divided equally among servers")
    parser.add_argument("--small-segment-budget", type=int,
                        help="total packed small segments, divided equally among servers")
    parser.add_argument("--memory-node", required=True)
    parser.add_argument("--region-bytes", type=int, required=True)
    parser.add_argument("--timeout", type=int, default=300)
    args = parser.parse_args()
    count = len(args.server_cpu)
    clients = len(args.client_cpu)
    # The layout reserves 16 authority and four recovery lanes.
    lanes = max(24, clients + 20)
    if count not in (1, 2, 4) or args.timeout <= 0 or args.server_workers <= 0:
        parser.error("requires 1/2/4 server CPU assignments, positive workers and timeout")
    extent_budget = args.general_extent_budget or count * 16384
    if args.general_extent_budget is not None and args.general_extent_budget <= 0:
        parser.error("general extent budget must be positive")
    if extent_budget % count or extent_budget // count > 0xffffffff:
        parser.error("general extent budget must divide evenly into u32 server limits")
    if args.small_segment_budget is not None and (
            args.small_segment_budget <= 0 or args.small_segment_budget % count
            or args.small_segment_budget // count > 0xffffffff):
        parser.error("small segment budget must be positive and divide evenly into u32 server limits")
    small_segments = None if args.small_segment_budget is None else args.small_segment_budget // count
    for name in ("formatter", "server", "preload", "io500", "profile", "library_dir"):
        setattr(args, name, getattr(args, name).resolve(strict=True))
    args.output = args.output.absolute()
    args.run_root = args.run_root.absolute()
    if args.run_root.exists():
        parser.error("run root must not exist")
    args.output.mkdir(parents=True, exist_ok=False)
    bind = ["numactl", "--membind=" + args.memory_node]
    environment = os.environ.copy()
    for key in ("LD_PRELOAD", "LEGOFS_NAMESPACE_CLIENT_CONFIG", "LEGOFS_NAMESPACE_ROOT", "DISPLAY", "XAUTHORITY"):
        environment.pop(key, None)
    environment["LD_LIBRARY_PATH"] = str(args.library_dir)
    environment["LEGOFS_NAMESPACE_EVIDENCE_DIR"] = str(args.output)
    environment["LEGOFS_SERVING_CQ_WAIT_MODE"] = args.cq_wait_mode
    environment["LEGOFS_SERVING_AUTHORITY_WAIT_MODE"] = args.authority_wait_mode
    format_config = dict(version=1, cluster_id=list(os.urandom(16)), format_generation=3,
                         provisioner_generation=1, root=str(args.run_root), device=str(args.run_root / "region"),
                         region_size=args.region_bytes, authority_count=count, max_clients=lanes,
                         alignment=4096, cluster_generation=7, log_stream_generation=1,
                         dispatch_workers=args.server_workers, max_general_extents=extent_budget // count, small_segments=small_segments)
    input_path = args.output / "format.json"
    input_path.write_text(json.dumps(format_config, indent=2))
    result = {"mode": "namespace-io500-bringup", "clients": clients, "servers": count,
              "server_workers": args.server_workers, "server_cpus": args.server_cpu,
              "client_cpus": args.client_cpu, "memory_node": args.memory_node,
              "region_bytes": args.region_bytes,
              "general_extent_budget": extent_budget,
              "small_segment_budget": args.small_segment_budget,
              "cq_wait_mode": args.cq_wait_mode, "authority_wait_mode": args.authority_wait_mode,
              "performance_accepted": False, "commands": [],
              "sha256": {name: digest(getattr(args, name)) for name in ("formatter", "server", "preload", "io500", "profile")}}
    servers, logs = [], []
    workload = None
    owned_root = None
    try:
        command = bind + [str(args.formatter), str(input_path)]
        result["commands"].append(command)
        with (args.output / "format.log").open("wb") as log:
            subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, env=environment, check=True, timeout=120)
        info = args.run_root.stat()
        owned_root = (info.st_dev, info.st_ino)
        endpoints = []
        for authority, cpu in enumerate(args.server_cpu):
            log = (args.output / f"server-{authority}.log").open("wb")
            logs.append(log)
            env = dict(environment, LEGOFS_SERVING_TRANSPORT="namespace-cxl-genesis",
                       LEGOFS_NAMESPACE_CONFIG=str(args.run_root / f"server-{authority}.json"),
                       LEGOFS_SERVER_ADDR="127.0.0.1:0", LEGOFS_SERVER_RUNTIME_WORKERS=str(args.server_workers),
                       LEGOFS_OBSERVATION_MODE="off")
            command = bind + ["--physcpubind=" + cpu, str(args.server)]
            result["commands"].append(command)
            servers.append(subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, env=env))
        deadline = time.monotonic() + 30
        for authority, server in enumerate(servers):
            while True:
                if server.poll() is not None:
                    raise RuntimeError(f"server {authority} exited before ready")
                text = (args.output / f"server-{authority}.log").read_text(errors="replace")
                ready = next((line for line in text.splitlines() if line.startswith("LEGOFS_NAMESPACE_READY ")), None)
                if ready:
                    endpoints.append(dict(authority=authority, address=ready.split("address=", 1)[1]))
                    break
                if time.monotonic() > deadline:
                    raise TimeoutError("server readiness")
                time.sleep(0.02)
        client = dict(version=1, manifest=str(args.run_root / "manifest"), device=str(args.run_root / "region"),
                      region_size=args.region_bytes, max_clients=lanes, alignment=4096, lane_id=0,
                      exec_incarnation=31, endpoints=endpoints)
        client_paths = []
        for rank in range(clients):
            client_path = args.output / f"client-{rank}.json"
            client_path.write_text(json.dumps(dict(client, lane_id=rank), indent=2))
            client_paths.append(str(client_path))
        profile = configparser.ConfigParser(interpolation=None, strict=False)
        profile.optionxform = str
        profile.read(args.profile)
        profile["global"]["datadir"] = "/legofs-namespace/io500"
        profile["global"]["resultdir"] = str(args.output / "io500-results")
        profile["global"]["timestamp-datadir"] = "FALSE"
        profile["global"]["timestamp-resultdir"] = "FALSE"
        for section in ("find", "find-easy", "find-hard"):
            if section in profile:
                profile[section]["nproc"] = str(clients)
        ini = args.output / "io500.ini"
        with ini.open("w") as stream:
            profile.write(stream)
        env = dict(environment, OMPI_ALLOW_RUN_AS_ROOT="1", OMPI_ALLOW_RUN_AS_ROOT_CONFIRM="1")
        rank_config = args.output / "ranks.json"
        rank_config.write_text(json.dumps(dict(clients=client_paths, cpus=args.client_cpu,
            memory_node=args.memory_node, preload=str(args.preload), io500=str(args.io500), ini=str(ini))))
        command = [sys.executable, str(Path(__file__).with_name("run_namespace_io500_rank.py")), str(rank_config)]
        if clients > 1:
            command = [args.mpirun, "-n", str(clients), "--bind-to", "none"] + command
        result["commands"].append(command)
        with (args.output / "io500.log").open("wb") as log:
            workload = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, env=env, start_new_session=True)
            result["io500_rc"] = workload.wait(timeout=args.timeout)
    except Exception as error:
        result["error"] = repr(error)
    finally:
        if workload is not None and workload.poll() is None:
            os.killpg(workload.pid, signal.SIGKILL)
            workload.wait()
        for server in servers:
            if server.poll() is None:
                server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
        for log in logs:
            log.close()
        result["server_children_reaped"] = all(server.poll() is not None for server in servers)
        if owned_root is not None:
            info = args.run_root.stat()
            if (info.st_dev, info.st_ino) == owned_root:
                shutil.rmtree(args.run_root)
        result["run_root_removed"] = not args.run_root.exists()
        log_path = args.output / "io500.log"
        result["phases"] = phase_results(log_path.read_text(errors="replace")) if log_path.exists() else []
        result["all22_completed"] = tuple(row["phase"] for row in result["phases"]) == EXPECTED_PHASES
        result["namespace_evidence_files"] = sorted(path.name for path in args.output.glob("namespace-serving-*.json"))
        (args.output / "result.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result))
    return 0 if result.get("io500_rc") == 0 and result["all22_completed"] and "error" not in result else 1


if __name__ == "__main__":
    raise SystemExit(main())
