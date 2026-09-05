#!/usr/bin/env python3
"""Check nonblocking logical handoff and D-closed physical lane reuse."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess


ROOT = Path(__file__).resolve().parent
MODULE = ROOT / "DirectMutationNonblockingRollover.tla"
FEATURES = frozenset(
    {
        "CAPACITY_SIGNAL",
        "APPLY_PREFIX",
        "CATALOG_CLOSE",
        "QSBR_GRACE",
        "FRESH_LANE_HANDOFF",
        "DURABLE_BEFORE_REUSE",
        "FRESH_GENERATION",
        "STATE_DRIVEN_BACKPRESSURE",
        "BOUNDED_BATCH",
        "BOUNDED_FOREGROUND",
        "WORKER_FAIRNESS",
    }
)
EXPECTED = {
    "CAPACITY_SIGNAL": "LIVENESS",
    "APPLY_PREFIX": "DetachRequiresApplied",
    "CATALOG_CLOSE": "DetachRequiresCatalogClose",
    "QSBR_GRACE": "DetachRequiresGrace",
    "FRESH_LANE_HANDOFF": "LIVENESS",
    "DURABLE_BEFORE_REUSE": "ReuseRequiresDurable",
    "FRESH_GENERATION": "FreshGrantUsesFreshGeneration",
    "STATE_DRIVEN_BACKPRESSURE": "NoInternalEIO",
    "BOUNDED_BATCH": "BoundedWorkerBatch",
    "BOUNDED_FOREGROUND": "BoundedForegroundWork",
    "WORKER_FAIRNESS": "LIVENESS",
}
INVARIANTS = (
    "TypeOK",
    "BoundedWorkerBatch",
    "BoundedForegroundWork",
    "AppliedRequiresCompleteWork",
    "NoInternalEIO",
    "DetachRequiresApplied",
    "DetachRequiresCatalogClose",
    "DetachRequiresGrace",
    "ReuseRequiresDetached",
    "ReuseRequiresDurable",
    "FreshGrantUsesFreshGeneration",
    "PoolExhaustionBackpressures",
)
JAR_SHA256 = "fa18543e44ed5974a85bd2c60c0dc16620ae117680ea8e693d2691999ed90b22"


def feature_set(features: frozenset[str]) -> str:
    return "{" + ", ".join(json.dumps(item) for item in sorted(features)) + "}"


def config(
    features: frozenset[str],
    *,
    fresh_lane_available: bool,
    persistence_available: bool,
    check_liveness: bool,
) -> str:
    lines = [
        "SPECIFICATION FairSpec",
        "CONSTANTS",
        f"  EnabledFeatures = {feature_set(features)}",
        "  RetryLimit = 2",
        "  LaneCapacity = 5",
        "  BatchLimit = 2",
        "  ForegroundLimit = 1",
        f"  FreshLaneAvailable = {'TRUE' if fresh_lane_available else 'FALSE'}",
        f"  PersistenceAvailable = {'TRUE' if persistence_available else 'FALSE'}",
    ]
    lines.extend(f"INVARIANT {name}" for name in INVARIANTS)
    if check_liveness:
        lines.append("PROPERTY ClientEventuallySucceeds")
    lines.append("CHECK_DEADLOCK FALSE")
    return "\n".join(lines) + "\n"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    digest.update(path.read_bytes())
    return digest.hexdigest()


def violation(log: str) -> str | None:
    match = re.search(r"Invariant ([A-Za-z0-9_]+) is violated", log)
    if match:
        return match.group(1)
    if "Temporal properties were violated" in log or "is violated by the behavior" in log:
        return "LIVENESS"
    return None


def run(
    java: str,
    jar: Path,
    output: Path,
    name: str,
    features: frozenset[str],
    workers: int,
    *,
    fresh_lane_available: bool,
    persistence_available: bool,
    check_liveness: bool,
) -> dict[str, object]:
    target = output / name
    target.mkdir(parents=True, exist_ok=True)
    cfg = target / "model.cfg"
    cfg.write_text(
        config(
            features,
            fresh_lane_available=fresh_lane_available,
            persistence_available=persistence_available,
            check_liveness=check_liveness,
        ),
        encoding="utf-8",
    )
    command = [
        java,
        "-XX:+UseParallelGC",
        "-cp",
        str(jar),
        "tlc2.TLC",
        "-workers",
        str(workers),
        "-config",
        str(cfg),
        "-metadir",
        str(target / "states"),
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
    (target / "tlc.log").write_text(completed.stdout, encoding="utf-8")
    result = {
        "name": name,
        "features": sorted(features),
        "fresh_lane_available": fresh_lane_available,
        "persistence_available": persistence_available,
        "exit_status": completed.returncode,
        "complete": "Model checking completed. No error has been found." in completed.stdout,
        "violation": violation(completed.stdout),
    }
    (target / "result.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--java", default="java")
    parser.add_argument(
        "--jar",
        type=Path,
        default=ROOT.parent / "io500-fsync-pipeline" / ".tools" / "tla2tools-1.7.2.jar",
    )
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    args.jar = args.jar.resolve()
    args.output_root = args.output_root.resolve()
    if not args.jar.is_file() or sha256(args.jar) != JAR_SHA256:
        raise SystemExit(f"missing or untrusted locked TLC jar: {args.jar}")
    if args.workers < 1:
        parser.error("--workers must be positive")

    args.output_root.mkdir(parents=True, exist_ok=True)
    results = [
        run(
            args.java,
            args.jar,
            args.output_root,
            "positive-slow-persistence",
            FEATURES,
            args.workers,
            fresh_lane_available=True,
            persistence_available=False,
            check_liveness=True,
        ),
        run(
            args.java,
            args.jar,
            args.output_root,
            "positive-eventual-reuse",
            FEATURES,
            args.workers,
            fresh_lane_available=True,
            persistence_available=True,
            check_liveness=True,
        ),
        run(
            args.java,
            args.jar,
            args.output_root,
            "bounded-pool-exhaustion",
            FEATURES,
            args.workers,
            fresh_lane_available=False,
            persistence_available=False,
            check_liveness=False,
        ),
    ]
    if not all(result["complete"] for result in results):
        raise SystemExit("positive rollover protocol failed")

    for removed, expected in EXPECTED.items():
        persistence_available = removed == "DURABLE_BEFORE_REUSE"
        result = run(
            args.java,
            args.jar,
            args.output_root,
            f"without-{removed.lower()}",
            FEATURES - {removed},
            args.workers,
            fresh_lane_available=True,
            persistence_available=persistence_available,
            check_liveness=expected == "LIVENESS",
        )
        results.append(result)
        if result["violation"] != expected:
            raise SystemExit(
                f"removing {removed} produced {result['violation']!r}, expected {expected!r}"
            )

    summary = {
        "status": "PASS",
        "model_sha256": sha256(MODULE),
        "positive_slow_persistence": "PASS",
        "positive_eventual_reuse": "PASS",
        "bounded_pool_exhaustion": "PASS",
        "inclusion_minimal_features": sorted(FEATURES),
        "single_feature_deletions_rejected": EXPECTED,
        "results": results,
    }
    (args.output_root / "summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
