#!/usr/bin/env python3
"""Run bounded TLC checks and identify the inclusion-minimal pipeline.

The suite deliberately separates structural CXL layout facts from runtime
handoff operations.  A positive candidate excludes every endpoint-wide
handoff feature.  Each candidate feature is then removed alone and must
produce the expected invariant counterexample.
"""

from __future__ import annotations

import argparse
import hashlib
import itertools
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import urllib.request


MODEL_ROOT = Path(__file__).resolve().parent.parent
MODULE = MODEL_ROOT / "IO500FsyncPipeline.tla"

PIPELINE_FEATURES = frozenset(
    {
        "IMMUTABLE_EXTENTS",
        "UNIQUE_EXTENT_RANGES",
        "CONTROL_PAYLOAD_PARTITION",
        "QUEUE_HAPPENS_BEFORE",
        "RECEIPT_AFTER_PERSIST_FENCE",
        "D_REQUIRES_RECEIPT",
        "CONTINUOUS_D_PREFIX",
        "FSYNC_CAPTURE_V",
        "FSYNC_WAIT_D",
        "RECOVERY_FROM_D",
    }
)

LEGACY_HANDOFF_FEATURES = frozenset(
    {
        "GLOBAL_APPLICATION_ADMISSION",
        "ENDPOINT_CALL_GATE",
        "DRAIN_ALL_LANES",
        "HANDOFF_REQUEST_GRANT",
        "STOP_AUTHORITY_POLLING",
    }
)

EXPECTED_SINGLE_DELETION = {
    "IMMUTABLE_EXTENTS": {
        "SealedPayloadIsImmutable",
        "PublishedPayloadIsImmutable",
    },
    "UNIQUE_EXTENT_RANGES": {
        "NoWriterPersistenceRangeRace",
        "NoPersistenceRangeAlias",
    },
    "CONTROL_PAYLOAD_PARTITION": {"NoControlPayloadRangeRace"},
    "QUEUE_HAPPENS_BEFORE": {"DurablePayloadHasExactEvidence"},
    "RECEIPT_AFTER_PERSIST_FENCE": {"ReceiptHasPhysicalEvidence"},
    "D_REQUIRES_RECEIPT": {"DurablePayloadHasExactEvidence"},
    "CONTINUOUS_D_PREFIX": {"DurablePrefixIsContinuous"},
    "FSYNC_CAPTURE_V": {"FsyncReturnsCapturedVisibleCut"},
    "FSYNC_WAIT_D": {"FsyncReturnsCapturedVisibleCut"},
    "RECOVERY_FROM_D": {"RecoveryPublishesOnlyDurablePrefix"},
}

SAFETY_INVARIANTS = (
    "TypeOK",
    "SealedPayloadIsImmutable",
    "PublishedPayloadIsImmutable",
    "NoWriterPersistenceRangeRace",
    "NoPersistenceRangeAlias",
    "NoControlPayloadRangeRace",
    "ReceiptHasPhysicalEvidence",
    "DurablePayloadHasExactEvidence",
    "DurablePrefixIsContinuous",
    "FsyncReturnsCapturedVisibleCut",
    "RecoveryPublishesOnlyDurablePrefix",
)


def load_lock() -> dict[str, str]:
    values: dict[str, str] = {}
    for line in (MODEL_ROOT / "toolchain.lock").read_text(encoding="utf-8").splitlines():
        if not line or line.startswith("#"):
            continue
        key, value = line.split("=", 1)
        values[key] = value
    return values


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def provision_jar(tool_root: Path) -> Path:
    lock = load_lock()
    jar = tool_root / f"tla2tools-{lock['TLA_VERSION']}.jar"
    if not jar.exists():
        tool_root.mkdir(parents=True, exist_ok=True)
        temporary = jar.with_suffix(".download")
        urllib.request.urlretrieve(lock["TLA_URL"], temporary)
        temporary.replace(jar)
    identity = (str(jar.stat().st_size), sha256(jar))
    expected = (lock["TLA_BYTES"], lock["TLA_SHA256"])
    if identity != expected:
        raise SystemExit(
            f"locked TLA+ tool identity mismatch: got={identity} expected={expected}"
        )
    return jar


def tla_set(features: frozenset[str]) -> str:
    return "{" + ", ".join(json.dumps(feature) for feature in sorted(features)) + "}"


def config_text(features: frozenset[str], scenario: str, liveness: bool) -> str:
    lines = [
        f"SPECIFICATION {'FairSpec' if liveness else 'Spec'}",
        "CONSTANTS",
        "  ExtentCount = 2",
        "  MaxValue = 1",
        f'  Scenario = "{scenario}"',
        f"  EnabledFeatures = {tla_set(features)}",
    ]
    lines.extend(f"INVARIANT {invariant}" for invariant in SAFETY_INVARIANTS)
    if liveness:
        lines.append("PROPERTY FsyncEventuallyReturns")
    lines.append("CHECK_DEADLOCK FALSE")
    return "\n".join(lines) + "\n"


def invariant_violation(log: str) -> str | None:
    patterns = (
        r"Invariant ([A-Za-z0-9_]+) is violated",
        r"Error: Invariant ([A-Za-z0-9_]+) is violated",
    )
    for pattern in patterns:
        match = re.search(pattern, log)
        if match:
            return match.group(1)
    return None


def state_counts(log: str) -> dict[str, int | None]:
    match = re.search(
        r"(?m)^(\d+) states generated, (\d+) distinct states found, "
        r"(\d+) states left on queue\.$",
        log,
    )
    return {
        "generated": int(match.group(1)) if match else None,
        "distinct": int(match.group(2)) if match else None,
        "queued": int(match.group(3)) if match else None,
    }


def run_tlc(
    *,
    java: str,
    jar: Path,
    output_root: Path,
    name: str,
    features: frozenset[str],
    scenario: str,
    liveness: bool,
    workers: int,
) -> dict[str, object]:
    run_root = output_root / name
    states = run_root / "states"
    states.mkdir(parents=True, exist_ok=True)
    config = run_root / "model.cfg"
    config.write_text(config_text(features, scenario, liveness), encoding="utf-8")
    command = [
        java,
        "-XX:+UseParallelGC",
        "-cp",
        str(jar),
        "tlc2.TLC",
        "-workers",
        str(workers),
        "-config",
        str(config),
        "-metadir",
        str(states),
        str(MODULE),
    ]
    completed = subprocess.run(
        command,
        cwd=MODEL_ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
    )
    log = completed.stdout
    (run_root / "tlc.log").write_text(log, encoding="utf-8")
    complete = "Model checking completed. No error has been found." in log
    result: dict[str, object] = {
        "name": name,
        "features": sorted(features),
        "scenario": scenario,
        "liveness": liveness,
        "exit_status": completed.returncode,
        "complete": complete,
        "violated_invariant": invariant_violation(log),
        "states": state_counts(log),
    }
    (run_root / "result.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return result


def pipeline_ticks(extents: int, write_ticks: int, persist_ticks: int) -> int:
    if extents < 1:
        return 0
    return write_ticks + persist_ticks + (extents - 1) * max(write_ticks, persist_ticks)


def serial_ticks(extents: int, write_ticks: int, persist_ticks: int) -> int:
    return extents * (write_ticks + persist_ticks)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--java", default=os.environ.get("JAVA", "java"))
    parser.add_argument("--tool-root", type=Path, default=MODEL_ROOT / ".tools")
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be positive")

    jar = provision_jar(args.tool_root)
    args.output_root.mkdir(parents=True, exist_ok=True)
    results: list[dict[str, object]] = []

    results.append(
        run_tlc(
            java=args.java,
            jar=jar,
            output_root=args.output_root,
            name="positive-pipeline-safety",
            features=PIPELINE_FEATURES,
            scenario="GENERAL",
            liveness=False,
            workers=args.workers,
        )
    )
    results.append(
        run_tlc(
            java=args.java,
            jar=jar,
            output_root=args.output_root,
            name="positive-pipeline-liveness",
            features=PIPELINE_FEATURES,
            scenario="DRAIN",
            liveness=True,
            workers=args.workers,
        )
    )

    current_handoff = PIPELINE_FEATURES | LEGACY_HANDOFF_FEATURES
    results.append(
        run_tlc(
            java=args.java,
            jar=jar,
            output_root=args.output_root,
            name="positive-current-handoff",
            features=current_handoff,
            scenario="GENERAL",
            liveness=False,
            workers=args.workers,
        )
    )

    for feature in sorted(PIPELINE_FEATURES):
        results.append(
            run_tlc(
                java=args.java,
                jar=jar,
                output_root=args.output_root,
                name=f"delete-{feature.lower().replace('_', '-')}",
                features=PIPELINE_FEATURES - {feature},
                scenario="GENERAL",
                liveness=False,
                workers=args.workers,
            )
        )

    failures: list[str] = []
    for result in results[:3]:
        if result["exit_status"] != 0 or not result["complete"]:
            failures.append(f"positive check failed: {result['name']}")
    deletion_results = results[3:]
    for feature, result in zip(sorted(PIPELINE_FEATURES), deletion_results, strict=True):
        observed = result["violated_invariant"]
        if result["exit_status"] == 0 or observed not in EXPECTED_SINGLE_DELETION[feature]:
            failures.append(
                f"deletion {feature} did not yield an expected counterexample: {observed}"
            )

    # These equations are a discrete two-stage flow-shop lower bound.  They
    # intentionally demonstrate that overlap alone is at most a 2x win; an
    # order-of-magnitude result also requires reducing persistence work P.
    cost_examples = []
    for extents, write_ticks, persist_ticks in itertools.product((2, 4), (1, 3), (1, 3)):
        serial = serial_ticks(extents, write_ticks, persist_ticks)
        pipeline = pipeline_ticks(extents, write_ticks, persist_ticks)
        cost_examples.append(
            {
                "extents": extents,
                "write_ticks": write_ticks,
                "persist_ticks": persist_ticks,
                "serial_ticks": serial,
                "pipeline_ticks": pipeline,
                "speedup": serial / pipeline,
            }
        )

    summary = {
        "schema": "legofs.io500-fsync-formal-suite.v1",
        "status": "failed" if failures else "passed",
        "scope": "bounded two-extent write/persist/fsync/recovery protocol",
        "model_sha256": sha256(MODULE),
        "tool_sha256": sha256(jar),
        "pipeline_features": sorted(PIPELINE_FEATURES),
        "legacy_handoff_features_excluded": sorted(LEGACY_HANDOFF_FEATURES),
        "minimality": "inclusion-minimal under single-feature deletion",
        "cost_model": {
            "serial": "N*(W+P)",
            "pipeline": "W+P+(N-1)*max(W,P)",
            "maximum_overlap_only_speedup": 2.0,
            "examples": cost_examples,
        },
        "failures": failures,
        "results": results,
    }
    (args.output_root / "suite-result.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
