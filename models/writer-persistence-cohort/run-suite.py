#!/usr/bin/env python3
"""Check the minimal writer persistence cohort protocol with TLC."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import urllib.request


ROOT = Path(__file__).resolve().parent
MODULE = ROOT / "WriterPersistenceCohort.tla"

FEATURES = frozenset(
    {
        "VALIDATE_ALL_BEFORE_CLEAN",
        "CLEAN_REQUIRES_IMMUTABLE_SEAL",
        "SEAL_REVOKES_ALL_WRITE_ALIASES",
        "CLEAN_DRAIN_SAME_ORDERING_AGENT",
        "SHARED_PROVIDER_DRAIN",
        "HANDOFF_REQUIRES_CLOSED_ADMISSION",
        "HANDOFF_REQUIRES_BALANCED_LANE",
        "DRAIN_REQUIRES_HANDOFF",
        "HANDOFF_RELEASE_AFTER_DRAIN",
        "RECEIPT_AFTER_HANDOFF_RELEASE",
        "COHORT_FAILURE_ATOMIC",
        "D_REQUIRES_RECEIPT",
        "CONTINUOUS_D_PREFIX",
        "FSYNC_CAPTURE_CUT",
        "FSYNC_WAIT_PREFIX",
        "REUSE_AFTER_D",
    }
)

INVARIANTS = (
    "TypeOK",
    "CleanRequiresWholeCohortValidation",
    "CleanHasImmutableSeal",
    "SealRevokesAllWriteAliases",
    "CleanedPayloadCannotBeRedirtied",
    "CleanDrainUsesSameOrderingAgent",
    "OneProviderDrainPerCohort",
    "HandoffHasClosedAdmission",
    "HandoffHasBalancedLane",
    "DrainHasGrantedHandoff",
    "ReleasedHandoffHasDrain",
    "ReceiptHasSharedDrainEvidence",
    "ReceiptHasReleasedHandoff",
    "FailedCohortHasNoReceipt",
    "DurableHasReceipt",
    "DurableSetIsContinuousPrefix",
    "FsyncReturnsCapturedDurableCut",
    "ReuseRequiresDurability",
)

EXPECTED_DELETIONS = {
    "VALIDATE_ALL_BEFORE_CLEAN": {"CleanRequiresWholeCohortValidation"},
    "CLEAN_REQUIRES_IMMUTABLE_SEAL": {"CleanHasImmutableSeal"},
    "SEAL_REVOKES_ALL_WRITE_ALIASES": {"SealRevokesAllWriteAliases"},
    "CLEAN_DRAIN_SAME_ORDERING_AGENT": {"CleanDrainUsesSameOrderingAgent"},
    "SHARED_PROVIDER_DRAIN": {"OneProviderDrainPerCohort"},
    "HANDOFF_REQUIRES_CLOSED_ADMISSION": {"HandoffHasClosedAdmission"},
    "HANDOFF_REQUIRES_BALANCED_LANE": {"HandoffHasBalancedLane"},
    "DRAIN_REQUIRES_HANDOFF": {"DrainHasGrantedHandoff"},
    "HANDOFF_RELEASE_AFTER_DRAIN": {"ReleasedHandoffHasDrain"},
    # Without the release gate TLC may publish a receipt before either the
    # handoff or its transitively required drain, depending on exploration
    # order; both are direct counterexamples to this feature.
    "RECEIPT_AFTER_HANDOFF_RELEASE": {
        "ReceiptHasReleasedHandoff",
        "ReceiptHasSharedDrainEvidence",
    },
    # A failed cohort that fabricates a receipt violates both the direct
    # failure invariant and, earlier in TLC's configured invariant order, the
    # requirement that every receipt carry shared-drain evidence.
    "COHORT_FAILURE_ATOMIC": {
        "FailedCohortHasNoReceipt",
        "ReceiptHasSharedDrainEvidence",
    },
    "D_REQUIRES_RECEIPT": {"DurableHasReceipt"},
    "CONTINUOUS_D_PREFIX": {"DurableSetIsContinuousPrefix"},
    "FSYNC_CAPTURE_CUT": {"FsyncReturnsCapturedDurableCut"},
    "FSYNC_WAIT_PREFIX": {"FsyncReturnsCapturedDurableCut"},
    "REUSE_AFTER_D": {"ReuseRequiresDurability"},
}


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def load_lock() -> dict[str, str]:
    values: dict[str, str] = {}
    for line in (ROOT / "toolchain.lock").read_text(encoding="utf-8").splitlines():
        if line and not line.startswith("#"):
            key, value = line.split("=", 1)
            values[key] = value
    return values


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
        raise SystemExit(f"locked TLA+ tool mismatch: got={identity} expected={expected}")
    return jar


def tla_set(features: frozenset[str]) -> str:
    return "{" + ", ".join(json.dumps(feature) for feature in sorted(features)) + "}"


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
    lines = [
        f"SPECIFICATION {'FairSpec' if liveness else 'Spec'}",
        "CONSTANTS",
        "  JobCount = 2",
        f'  Scenario = "{scenario}"',
        f"  EnabledFeatures = {tla_set(features)}",
    ]
    lines.extend(f"INVARIANT {invariant}" for invariant in INVARIANTS)
    if liveness:
        lines.append("PROPERTY SuccessEventuallyDurable")
    lines.append("CHECK_DEADLOCK FALSE")
    config.write_text("\n".join(lines) + "\n", encoding="utf-8")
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
        MODULE.name,
    ]
    completed = subprocess.run(
        command,
        cwd=ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
    )
    log = completed.stdout
    (run_root / "tlc.log").write_text(log, encoding="utf-8")
    match = re.search(r"Invariant ([A-Za-z0-9_]+) is violated", log)
    result = {
        "name": name,
        "scenario": scenario,
        "features": sorted(features),
        "liveness": liveness,
        "exit_status": completed.returncode,
        "complete": "Model checking completed. No error has been found." in log,
        "violated_invariant": match.group(1) if match else None,
    }
    (run_root / "result.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--java", default=os.environ.get("JAVA", "java"))
    parser.add_argument("--tool-root", type=Path, default=ROOT.parent / "io500-fsync-pipeline" / ".tools")
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be positive")
    args.tool_root = args.tool_root.resolve()
    args.output_root = args.output_root.resolve()

    jar = provision_jar(args.tool_root)
    args.output_root.mkdir(parents=True, exist_ok=True)
    results = [
        run_tlc(
            java=args.java,
            jar=jar,
            output_root=args.output_root,
            name="positive-success-safety",
            features=FEATURES,
            scenario="SUCCESS",
            liveness=False,
            workers=args.workers,
        ),
        run_tlc(
            java=args.java,
            jar=jar,
            output_root=args.output_root,
            name="positive-failure-safety",
            features=FEATURES,
            scenario="FAILURE",
            liveness=False,
            workers=args.workers,
        ),
        run_tlc(
            java=args.java,
            jar=jar,
            output_root=args.output_root,
            name="positive-success-liveness",
            features=FEATURES,
            scenario="SUCCESS",
            liveness=True,
            workers=args.workers,
        ),
    ]

    for feature in sorted(FEATURES):
        results.append(
            run_tlc(
                java=args.java,
                jar=jar,
                output_root=args.output_root,
                name=f"delete-{feature.lower().replace('_', '-')}",
                features=FEATURES - {feature},
                scenario="FAILURE" if feature == "COHORT_FAILURE_ATOMIC" else "SUCCESS",
                liveness=False,
                workers=args.workers,
            )
        )

    failures: list[str] = []
    for result in results[:3]:
        if result["exit_status"] != 0 or not result["complete"]:
            failures.append(f"positive check failed: {result['name']}")
    for feature, result in zip(sorted(FEATURES), results[3:], strict=True):
        expected = EXPECTED_DELETIONS[feature]
        if result["exit_status"] == 0 or result["violated_invariant"] not in expected:
            failures.append(
                f"deletion {feature} expected one of {sorted(expected)}, "
                f"observed {result['violated_invariant']}"
            )

    summary = {
        "schema": "legofs.writer-persistence-cohort-formal-suite.v2",
        "status": "failed" if failures else "passed",
        "scope": "bounded two-job immutable early-clean and shared-drain persistence cohort",
        "model_sha256": sha256(MODULE),
        "tool_sha256": sha256(jar),
        "minimality": "inclusion-minimal under single-feature deletion",
        "features": sorted(FEATURES),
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
