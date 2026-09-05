#!/usr/bin/env python3
"""Check the inclusion-minimal direct-mutation rollover state machine."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess


ROOT = Path(__file__).resolve().parent
MODULE = ROOT / "DirectMutationRollover.tla"
FEATURES = frozenset(
    {
        "CAPACITY_SIGNAL",
        "APPLY_PREFIX",
        "DURABLE_BEFORE_REUSE",
        "CATALOG_CLOSE",
        "QSBR_GRACE",
        "FRESH_GENERATION",
        "STATE_DRIVEN_BACKPRESSURE",
    }
)
EXPECTED = {
    "CAPACITY_SIGNAL": "LIVENESS",
    "APPLY_PREFIX": "RetireRequiresApplied",
    "DURABLE_BEFORE_REUSE": "RetireRequiresDurable",
    "CATALOG_CLOSE": "RetireRequiresCatalogClose",
    "QSBR_GRACE": "RetireRequiresGrace",
    "FRESH_GENERATION": "RegrantUsesFreshGeneration",
    "STATE_DRIVEN_BACKPRESSURE": "NoInternalEIO",
}
INVARIANTS = (
    "TypeOK",
    "NoInternalEIO",
    "RetireRequiresApplied",
    "RetireRequiresDurable",
    "RetireRequiresCatalogClose",
    "RetireRequiresGrace",
    "RegrantUsesFreshGeneration",
)
JAR_SHA256 = "fa18543e44ed5974a85bd2c60c0dc16620ae117680ea8e693d2691999ed90b22"


def feature_set(features: frozenset[str]) -> str:
    return "{" + ", ".join(json.dumps(item) for item in sorted(features)) + "}"


def config(features: frozenset[str], *, check_liveness: bool) -> str:
    lines = [
        "SPECIFICATION FairSpec",
        "CONSTANTS",
        f"  EnabledFeatures = {feature_set(features)}",
        "  RetryLimit = 2",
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
    check_liveness: bool,
) -> dict[str, object]:
    target = output / name
    target.mkdir(parents=True, exist_ok=True)
    cfg = target / "model.cfg"
    cfg.write_text(config(features, check_liveness=check_liveness), encoding="utf-8")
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
            "positive",
            FEATURES,
            args.workers,
            check_liveness=True,
        )
    ]
    if not results[0]["complete"]:
        raise SystemExit("positive rollover protocol failed")

    for removed, expected in EXPECTED.items():
        result = run(
            args.java,
            args.jar,
            args.output_root,
            f"without-{removed.lower()}",
            FEATURES - {removed},
            args.workers,
            check_liveness=expected == "LIVENESS",
        )
        results.append(result)
        if result["violation"] != expected:
            raise SystemExit(
                f"removing {removed} produced {result['violation']!r}, expected {expected!r}"
            )

    summary = {
        "status": "PASS",
        "positive": "PASS",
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
