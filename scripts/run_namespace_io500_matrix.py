#!/usr/bin/env python3
"""Run a pinned, sequential full22 matrix across namespace and lifecycle builds.

All machine paths, placements, variants and case order come from --config.
--plan-only prints commands without creating a run. Completed and failed
bundles are never overwritten or automatically retried. This diagnostic does
not replace recovery/consistency testing or certify an official IO500 score.
--resume permits an analysis-only repair: all attempted workloads must verify,
and only this analysis script's hash may change. No workload is rerun.
"""
import argparse
import configparser
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import statistics
import subprocess
import sys
import time

from run_namespace_io500_bringup import EXPECTED_PHASES, phase_results


def save(path, value):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    temporary.replace(path)


def digest(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def cpu_set(masks):
    cpus = []
    for mask in masks:
        if not re.fullmatch(r"\d+(,\d+)*", mask):
            raise ValueError(f"CPU mask requires explicit comma-separated CPUs: {mask}")
        cpus.extend(int(value) for value in mask.split(","))
    if len(set(cpus)) != len(cpus):
        raise ValueError("CPU assignments overlap")
    return set(cpus)


def validate(config):
    if config["version"] != 1 or not config["cases"]:
        raise ValueError("requires version1 and explicit nonempty cases")
    if config["timeout"] <= 0 or config["region_bytes"] <= 0:
        raise ValueError("timeout and region size must be positive")
    if Path(config["run_root"]).parent != Path("/dev/shm"):
        raise ValueError("run root must be an explicit direct child of /dev/shm")
    required = {config[key] for key in ("io500", "profile", "verifier")}
    required.update(str(Path(__file__).with_name(name).resolve()) for name in
                    ("run_namespace_io500_matrix.py", "run_namespace_io500_bringup.py",
                     "run_namespace_io500_rank.py"))
    for variant in config["variants"].values():
        if variant["kind"] == "namespace":
            keys = ("server", "preload", "formatter")
        elif variant["kind"] == "lifecycle":
            keys = ("server", "preload", "inspector", "runner", "rank_launcher",
                    "placement_verifier", "directory_smoke")
        else:
            raise ValueError("unknown variant kind")
        required.update(variant[key] for key in keys)
    if not required <= config["sha256"].keys():
        raise ValueError("every executable, profile and runner requires a pinned SHA256")
    names, placements = set(), {}
    for case in config["cases"]:
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,95}", case["name"]) or case["name"] in names:
            raise ValueError("case names must be unique safe path components")
        names.add(case["name"])
        variant = config["variants"][case["variant"]]
        servers, clients = case["server_cpus"], case["client_cpus"]
        if len(servers) not in (1, 2, 4) or not clients or case["workers"] <= 0:
            raise ValueError("invalid server/client/worker count")
        if any("," in cpu for cpu in clients):
            raise ValueError("each client must have one assigned CPU")
        cpu_set(servers + clients)
        if any(case["workers"] > len(cpu_set([mask])) for mask in servers):
            raise ValueError("runtime workers exceed assigned cores")
        for key in ("general_extent_budget", "small_segment_budget"):
            if config[key] <= 0 or config[key] % len(servers):
                raise ValueError("resource budgets must divide equally among servers")
        if variant["kind"] == "lifecycle" and len(servers) != 1:
            raise ValueError("the lifecycle reference is single-server only")
        if case["axis"] not in ("client", "server", "server-fixed-cores"):
            raise ValueError("unknown scaling axis")
        if case["axis"] == "client" and len(servers) != 1:
            raise ValueError("client scaling must keep one server")
        if case["axis"] == "server-fixed-cores" and len(cpu_set(servers)) != 4:
            raise ValueError("fixed-core control requires four total server cores")
        level = len(clients) if case["axis"] == "client" else len(servers)
        key = (case["axis"], level)
        placement = (servers, clients, case["workers"])
        if key in placements and placement != placements[key]:
            raise ValueError("paired variants/repetitions must use identical placements")
        placements[key] = placement


def check_hashes(config):
    for path, expected in config["sha256"].items():
        if digest(path) != expected:
            raise ValueError(f"artifact changed: {path}")


def command(config, case, output):
    variant = config["variants"][case["variant"]]
    bundle = output / case["name"]
    if variant["kind"] == "namespace":
        argv = [sys.executable, str(Path(__file__).with_name("run_namespace_io500_bringup.py"))]
        options = {key: variant[key] for key in ("formatter", "server", "preload")}
        options.update({key: config[key] for key in ("io500", "profile", "library_dir",
            "run_root", "memory_node", "region_bytes", "timeout", "cq_wait_mode",
            "authority_wait_mode", "general_extent_budget", "small_segment_budget", "mpirun")})
        options.update(output=str(bundle), server_workers=case["workers"])
        for key, value in options.items():
            argv.extend(["--" + key.replace("_", "-"), str(value)])
        for role in ("server", "client"):
            for cpu in case[role + "_cpus"]:
                argv.extend(["--" + role + "-cpu", cpu])
        return argv
    if config["region_bytes"] % (1024 ** 3):
        raise ValueError("lifecycle region must be whole GiB")
    options = dict(claim="cxl-numa-samehost", run_id=case["name"],
        run_root=config["run_root"], bundle_dir=str(bundle), allowed_root=str(output),
        server_bin=variant["server"], intercept_so=variant["preload"],
        inspector_bin=variant["inspector"], io500_bin=config["io500"],
        io500_verify=config["verifier"], mpirun=config["mpirun"],
        config_source=config["profile"], server_port=variant["port"], server_count=1,
        mpi_ranks=len(case["client_cpus"]), packed_small_segments="on",
        small_segment_count=config["small_segment_budget"],
        durability_profile="coherent-seal-no-writeback", payload_persistence_owner="writer-receipt",
        close_batch_mode="batched", pool_max_extents=config["general_extent_budget"],
        write_arena_slots=64, client_read_cache="on", read_cache_entries=2048,
        timeout=config["timeout"], lifecycle_trace="off", numactl="/usr/bin/numactl",
        placement_verifier=variant["placement_verifier"], cpu_node=config["cpu_node"],
        memory_node=config["memory_node"], wrong_node=config["cpu_node"],
        serving_transport="cxl", serving_cursor_mode="owned",
        serving_cq_wait_mode=config["cq_wait_mode"],
        serving_authority_wait_mode=config["authority_wait_mode"], serving_max_clients=64,
        region_size_gib=config["region_bytes"] // (1024 ** 3),
        server_cpu=case["server_cpus"][0].split(",")[0], server_cpus=case["server_cpus"][0],
        server_runtime_workers=case["workers"], client_cpus=",".join(case["client_cpus"]),
        rank_launcher=variant["rank_launcher"])
    argv = [sys.executable, variant["runner"], "run"]
    for key, value in options.items():
        argv.extend(["--" + key.replace("_", "-"), str(value)])
    return argv


def normalized_profile(path):
    config = configparser.ConfigParser(interpolation=None, strict=False)
    config.read(path)
    for section, keys in {"global": ("datadir", "resultdir"),
                          "find": ("nproc",), "find-easy": ("nproc",),
                          "find-hard": ("nproc",)}.items():
        for key in keys:
            config.remove_option(section, key)
    return {section: dict(config[section]) for section in config.sections()}


def verify_bundle(config, case, bundle):
    result = json.loads((bundle / "result.json").read_text())
    rows = phase_results((bundle / "io500.log").read_text(errors="replace"))
    if tuple(row["phase"] for row in rows) != EXPECTED_PHASES:
        raise ValueError("missing, duplicate or out-of-order IO500 phase")
    if any(not math.isfinite(row["value"]) or row["value"] < 0 or
           not math.isfinite(row["seconds"]) or row["seconds"] <= 0 for row in rows):
        raise ValueError("invalid phase metric")
    if result.get("io500_rc") != 0:
        raise ValueError("IO500 did not exit successfully")
    kind = config["variants"][case["variant"]]["kind"]
    if kind == "namespace":
        if not (result.get("all22_completed") and result.get("server_children_reaped")
                and result.get("run_root_removed")):
            raise ValueError("namespace phase/cleanup gate failed")
        if (result["server_cpus"], result["client_cpus"], result["server_workers"]) != (
                case["server_cpus"], case["client_cpus"], case["workers"]):
            raise ValueError("actual namespace placement differs from case")
        ranks, endpoints = set(), []
        for path in bundle.glob("namespace-serving-*.json"):
            snapshot = json.loads(path.read_text())
            rank = snapshot["mpi_rank"]
            # The singleton path execs IO500 directly, without an MPI launcher.
            # Missing MPI rank is only unambiguous for that one-client case.
            if rank is None and len(case["client_cpus"]) == 1:
                rank = 0
            else:
                rank = int(rank)
            if rank in ranks:
                raise ValueError("duplicate final rank snapshot")
            ranks.add(rank)
            authorities = snapshot["authorities"]
            if sorted(a["authority_id"] for a in authorities) != list(range(len(case["server_cpus"]))):
                raise ValueError("missing/duplicate authority snapshot")
            endpoints.extend(authorities)
        if ranks != set(range(len(case["client_cpus"]))):
            raise ValueError("missing final rank snapshot")
        zero_fields = ("filesystem_tcp_requests_after_cxl_ready", "legacy_tarpc_calls_after_cxl_ready",
                       "blob_tcp_bytes_after_cxl_ready", "transport_fallbacks_after_cxl_ready",
                       "unsupported_serving_calls_after_cxl_ready")
        for endpoint in endpoints:
            if not (endpoint["sqe_submitted"] == endpoint["cqe_consumed"] > 0 and
                    endpoint["bootstrap_tcp_connections"] == endpoint["bootstrap_tcp_exchanges"] == 1):
                raise ValueError("endpoint completion/bootstrap accounting failed")
            if any(endpoint[key] != 0 for key in zero_fields):
                raise ValueError("post-ready TCP/legacy/fallback observed")
            reads = endpoint.get("namespace_file_reads")
            if reads is not None and reads["grants"] != reads["releases"]:
                raise ValueError("file read snapshot capability remains outstanding")
            pool = endpoint.get("namespace_read_mapping_pool")
            if pool is not None and (pool["failed"] or pool["live_views"] != 0 or
                                     pool["acquired_views"] != pool["released_views"]):
                raise ValueError("read mapping pool did not revoke every view")
        accounting = dict(endpoints=len(endpoints), sqe=sum(e["sqe_submitted"] for e in endpoints),
                          cqe=sum(e["cqe_consumed"] for e in endpoints), post_ready_slow_paths=0)
        rendered = bundle / "io500.ini"
    else:
        if result.get("verdict") != "accepted" or not result.get("cleanup", {}).get("absent"):
            raise ValueError("lifecycle runner rejected the reference")
        placement = result["cpu_llc_placement"]
        actual_clients = [str(c["requested_cpu"]) for c in placement["clients"]]
        actual_servers = placement["server"]["requested_cpus"]
        if (actual_clients != case["client_cpus"] or
                set(actual_servers) != cpu_set(case["server_cpus"]) or
                result["server_runtime_workers"] != case["workers"]):
            raise ValueError("actual reference placement differs from case")
        accounting = dict(lifecycle_verdict=result["verdict"])
        rendered = bundle / "config-effective.ini"
    if Path(config["run_root"]).exists():
        raise ValueError("run root remains")
    if normalized_profile(rendered) != normalized_profile(config["profile"]):
        raise ValueError("effective workload geometry changed")
    argv = [config["verifier"], str(bundle / "io500-results/config.ini"),
            str(bundle / "io500-results/result.txt"), "1"]
    checked = subprocess.run(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=30)
    (bundle / "matrix-verifier.log").write_text(checked.stdout)
    versions = re.findall(r"^(?:version\s*|result file ver\s*)=\s*(\S+)", checked.stdout, re.M)
    if (checked.returncode != 1 or "[OK] But this is an invalid run!" not in checked.stdout
            or len(versions) != 2 or versions[0] != versions[1]):
        raise ValueError("diagnostic verifier hash/version check failed")
    verification = dict(command=argv, verifier_rc=checked.returncode, expected_diagnostic_invalid=True,
                        accounting=accounting, phases=rows, performance_accepted=False)
    save(bundle / "matrix-verification.json", verification)
    return verification


def write_report(output, records):
    groups = {}
    for record in records:
        if record["status"] != "passed":
            continue
        case = record["case"]
        level = len(case["client_cpus"]) if case["axis"] == "client" else len(case["server_cpus"])
        groups.setdefault((case["axis"], case["variant"]), {}).setdefault(level, []).append(record)
    lines = ["# Full22 diagnostic performance matrix", "",
             "Medians of completed samples; cell brackets show min–max. Ratios are throughput ratios.",
             "Same configured workload; short fixed-work stages may have substantial variance.",
             "Official verifier INVALID is expected. This report is not a recovery or consistency verdict.", ""]
    medians = {}
    for group, levels in groups.items():
        ordered = sorted(levels)
        label = "C" if group[0] == "client" else "S"
        lines += [f"## {group[0]} / {group[1]}", "",
                  ", ".join(f"{level}{label}: {len(levels[level])} samples" for level in ordered), ""]
        fixed_cores = group[0] == "server-fixed-cores"
        if fixed_cores:
            lines += ["Total server cores are fixed at four. Ratios compare equal CPU budgets;",
                      "dividing them by server count would not measure CPU scaling efficiency.", ""]
        columns = ["Phase", "Unit"] + [f"{level}{label}" for level in ordered]
        columns += [f"{level}{label}/{ordered[0]}{label}" for level in ordered[1:]]
        if not fixed_cores:
            columns += [f"{level}{label} efficiency" for level in ordered[1:]]
        lines += ["| " + " | ".join(columns) + " |", "|" + "---|" * len(columns)]
        for index, phase in enumerate(EXPECTED_PHASES):
            values = {level: [r["verification"]["phases"][index]["value"] for r in samples]
                      for level, samples in levels.items()}
            scores = {level: statistics.median(v) for level, v in values.items()}
            medians[(group, phase)] = scores
            unit = levels[ordered[0]][0]["verification"]["phases"][index]["unit"]
            cells = [phase, unit] + [f"{scores[n]:.6f} [{min(values[n]):.6f}, {max(values[n]):.6f}]" for n in ordered]
            base = scores[ordered[0]]
            cells += [f"{scores[n] / base:.3f}×" if base else "N/A" for n in ordered[1:]]
            if not fixed_cores:
                cells += [f"{100 * scores[n] / base * ordered[0] / n:.1f}%" if base else "N/A" for n in ordered[1:]]
            lines.append("| " + " | ".join(cells) + " |")
        lines.append("")
    # The conventional reference/current labels opt into an architecture A/B table.
    if ("client", "reference") in groups and ("client", "current") in groups:
        levels = sorted(groups[("client", "reference")].keys() & groups[("client", "current")].keys())
        lines += ["## Single-server current/reference", "",
                  "| Phase | " + " | ".join(f"{n}C" for n in levels) + " |",
                  "|" + "---|" * (1 + len(levels))]
        for phase in EXPECTED_PHASES:
            old = medians[(("client", "reference"), phase)]
            new = medians[(("client", "current"), phase)]
            cells = [f"{new[n] / old[n]:.3f}× ({100 * (new[n] / old[n] - 1):+.1f}%)" if old[n] else "N/A" for n in levels]
            lines.append("| " + " | ".join([phase] + cells) + " |")
    (output / "performance.md").write_text("\n".join(lines) + "\n")


def run(config, output, resume=False):
    validate(config)
    check_hashes(config)
    if Path(config["run_root"]).exists():
        raise ValueError("run root already exists")
    # Keep the inode after release: unlinking a lock allows concurrent owners.
    with Path(config["run_root"] + ".matrix.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return run_locked(config, output, resume)


def resume_records(config, output):
    previous_config = json.loads((output / "config.json").read_text())
    previous = json.loads((output / "matrix.json").read_text())
    # No benchmark/placement/profile/other-runner drift during an analysis repair.
    allowed = json.loads(json.dumps(previous_config))
    script = str(Path(__file__).resolve())
    allowed["sha256"][script] = config["sha256"][script]
    if allowed != config or previous["status"] != "failed":
        raise ValueError("resume requires a failed analysis and unchanged benchmark inputs")
    records = previous["cases"]
    if [r["case"] for r in records] != config["cases"][:len(records)]:
        raise ValueError("resume case prefix differs from configured order")
    number = 1
    while (output / f"resume-{number}.json").exists():
        number += 1
    save(output / f"resume-{number}.json", dict(config=previous_config, matrix=previous,
         identity=json.loads((output / "identity.json").read_text()), requested_unix=time.time()))
    for record in records:
        if record.get("runner_rc") != 0:
            raise ValueError("resume never retries a failed workload")
        record["verification"] = verify_bundle(config, record["case"], output / record["case"]["name"])
        if "error" in record:
            record["repaired_analysis_error"] = record.pop("error")
        record["status"] = "passed"
    return records


def run_locked(config, output, resume=False):
    if resume:
        records = resume_records(config, output)
    else:
        output.mkdir(parents=True, exist_ok=False)
        records = []
    save(output / "config.json", config)
    save(output / "identity.json", dict(pid=os.getpid(), proc_stat=Path("/proc/self/stat").read_text(),
         boot_id=Path("/proc/sys/kernel/random/boot_id").read_text().strip(), host=os.uname().nodename,
         uname=list(os.uname()), started_unix=time.time(), nice=os.getpriority(os.PRIO_PROCESS, 0)))
    for case in config["cases"][len(records):]:
        record = dict(case=case, command=command(config, case, output), status="running", started_unix=time.time())
        records.append(record)
        save(output / "matrix.json", dict(status="running", cases=records))
        print("Starting " + case["name"], flush=True)
        try:
            check_hashes(config)
            environment = {key: value for key, value in os.environ.items()
                           if not key.startswith(("LEGOFS_", "INTERCEPT_")) and key != "LD_PRELOAD"}
            environment["LD_LIBRARY_PATH"] = config["library_dir"]
            with (output / (case["name"] + ".log")).open("wb") as log:
                completed = subprocess.run(record["command"], stdout=log, stderr=subprocess.STDOUT, env=environment)
            record["runner_rc"] = completed.returncode
            if completed.returncode:
                raise ValueError(f"runner exited {completed.returncode}; inspect preserved case log")
            check_hashes(config)
            record["verification"] = verify_bundle(config, case, output / case["name"])
            record["status"] = "passed"
        except Exception as error:
            record.update(status="failed", error=repr(error))
        record["finished_unix"] = time.time()
        status = "failed" if record["status"] == "failed" else "running"
        save(output / "matrix.json", dict(status=status, cases=records))
        write_report(output, records)
        print(case["name"] + ": " + record["status"], flush=True)
        if record["status"] == "failed":
            return 1
    save(output / "matrix.json", dict(status="completed", cases=records))
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--plan-only", action="store_true")
    parser.add_argument("--resume", action="store_true", help="repair analysis and continue, without rerunning workloads")
    args = parser.parse_args()
    config = json.loads(args.config.read_text())
    output = args.output.absolute()
    validate(config)
    if args.plan_only:
        print(json.dumps([dict(case=case, command=command(config, case, output)) for case in config["cases"]], indent=2))
        return 0
    return run(config, output, args.resume)


if __name__ == "__main__":
    raise SystemExit(main())
