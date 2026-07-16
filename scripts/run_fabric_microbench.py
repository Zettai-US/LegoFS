#!/usr/bin/env python3

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import time
from typing import Any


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
EXPECTED_SCALAR_CONTROL_OPS = 66
EXPECTED_BATCHED_CONTROL_OPS = 18
MAX_BATCHED_CONTROL_OPS = EXPECTED_SCALAR_CONTROL_OPS // 2
EXPECTED_BLOB_CONTROL_OPS = 66
FABRIC_REGION_ID = "62616466732d6661627269632d62656e"
OWNED_PREFIX = "badfs-fabric-microbench-"
OWNERSHIP_MARKER = ".badfs-fabric-microbench-owned"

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
        "BADFS_FABRIC_MICROBENCH_MODE": mode,
        "BADFS_SERVER_ADDR": address,
        "BADFS_SERVERS": address,
        "BADFS_BACKEND": "memory",
        "BADFS_DISABLE_WAL": "1",
        "BADFS_WAL": "0",
        "BADFS_SNAPSHOT_EVERY": "1000000",
        "BADFS_FABRIC_REGION_ID": FABRIC_REGION_ID,
        "BADFS_FABRIC_REGION_SIZE": str(STAGING_REGION_BYTES),
        "BADFS_FABRIC_DEVICE": str(device),
        "BADFS_FABRIC_SLOT_SIZE": str(STAGING_SLOT_BYTES),
        "BADFS_FABRIC_STAGED_IO": "1" if staged else "0",
        "BADFS_FABRIC_BATCHED_IO": "1" if batched else "0",
        "BADFS_TRUSTED_DIRECT_FINAL": "0",
        "BADFS_DISABLE_FABRIC_MMAP": "0",
        "BADFS_BENCH_FILE_SIZE": str(FILE_SIZE_BYTES),
        "BADFS_BENCH_BLOCK_SIZE": str(APPLICATION_CALL_BYTES),
        "BADFS_BENCH_ITERATIONS": str(ITERATIONS),
        "BADFS_BENCH_PATH": f"/fabric-microbench-{mode}.dat",
        "BADFS_TRACK_OPEN_SET": "1",
        "RUST_LOG": "warn",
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
    assignments = _parse_assignments(line, "badfs_bench")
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
        "benchmark": _parse_benchmark(_one_prefixed_line(lines, "badfs_bench ")),
        "client_stats": _parse_stats(
            _one_prefixed_line(lines, "badfs_fabric_client_stats "),
            "badfs_fabric_client_stats",
            server=False,
        ),
        "server_stats": _parse_stats(
            _one_prefixed_line(lines, "badfs_fabric_server_stats "),
            "badfs_fabric_server_stats",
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
    if batched > MAX_BATCHED_CONTROL_OPS:
        raise RunnerError(
            f"batched-staged control_ops={batched}, limit {MAX_BATCHED_CONTROL_OPS}"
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
            raise RunnerError(f"badfs-server exited during startup with rc={process.returncode}")
        try:
            with socket.create_connection((host, int(port_text)), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RunnerError(f"badfs-server did not listen at {address}")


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
) -> dict[str, Any]:
    mode_dir = run_root / mode
    mode_dir.mkdir(mode=0o700)
    device = mode_dir / "staging-region.bin"
    with device.open("xb") as staging:
        staging.truncate(STAGING_REGION_BYTES)
    environment = os.environ.copy()
    environment.update(mode_environment(mode, device, address))
    server_log = mode_dir / "server.log"
    process: subprocess.Popen[Any] | None = None
    output = ""
    try:
        with server_log.open("wb") as log:
            process = subprocess.Popen(
                [str(server_binary)],
                env=environment,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
            _wait_for_server(process, address)
            try:
                completed = subprocess.run(
                    [str(bench_binary)],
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
                    f"{mode} badfs-bench exited rc={completed.returncode}:\n{output[-4000:]}"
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
    parsed["bench_output_sha256"] = _sha256_text(output)
    parsed["server_log_sha256"] = _sha256_file(server_log)
    shutil.rmtree(mode_dir)
    return parsed


def _parse_arguments(argv: list[str]) -> argparse.Namespace:
    repo = Path(__file__).resolve().parents[1]
    default_target = Path(os.environ.get("CARGO_TARGET_DIR", repo / "target"))
    parser = argparse.ArgumentParser(
        description="Run a bounded scalar, batched, and Blob BadFS fabric comparison."
    )
    parser.add_argument(
        "--artifact-dir",
        type=Path,
        default=Path(os.environ.get("BADFS_FABRIC_ARTIFACT_DIR", default_target / "release")),
        help="directory containing badfs-server and badfs-bench",
    )
    parser.add_argument("--run-root", type=Path, required=True)
    parser.add_argument("--result-file", type=Path)
    parser.add_argument("--server-port", type=int, default=34569)
    return parser.parse_args(argv)


def _validate_arguments(args: argparse.Namespace) -> tuple[Path, Path, Path, Path | None]:
    artifact_dir = args.artifact_dir.expanduser().resolve()
    server_binary = artifact_dir / "badfs-server"
    bench_binary = artifact_dir / "badfs-bench"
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
    return run_root, server_binary, bench_binary, result_file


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
        run_root, server_binary, bench_binary, result_file = _validate_arguments(args)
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
            "badfs_server": str(server_binary) if server_binary else None,
            "badfs_server_sha256": _sha256_file(server_binary) if server_binary else None,
            "badfs_bench": str(bench_binary) if bench_binary else None,
            "badfs_bench_sha256": _sha256_file(bench_binary) if bench_binary else None,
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
