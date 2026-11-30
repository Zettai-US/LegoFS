#!/usr/bin/env python3
"""Exercise directory helpers through a preloaded LegoFS POSIX path."""

from __future__ import annotations

import json
import os
from pathlib import Path
import sys


SCHEMA = "legofs.posix.directory-smoke.v1"


def run(base: Path) -> dict[str, object]:
    base = base.resolve(strict=True)
    directory = base / "directory-smoke"
    payload = directory / "payload.bin"
    directory.mkdir(mode=0o755)
    descriptor = os.open(payload, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o644)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)

    resolved = Path(os.path.realpath(directory))
    if resolved != directory:
        raise RuntimeError(f"realpath returned {resolved}, expected {directory}")

    directory_descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        names = sorted(entry.name for entry in os.scandir(directory))
        if names != [payload.name]:
            raise RuntimeError(f"directory entries differ: {names}")
        metadata = os.stat(payload.name, dir_fd=directory_descriptor)
        if metadata.st_size != 0:
            raise RuntimeError(f"empty payload has size {metadata.st_size}")
    finally:
        os.close(directory_descriptor)

    payload.unlink()
    directory.rmdir()
    return {
        "schema_version": SCHEMA,
        "realpath": str(resolved),
        "entry": payload.name,
        "size": 0,
        "cleaned": not directory.exists(),
    }


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(f"usage: {Path(argv[0]).name} BASE_PATH", file=sys.stderr)
        return 64
    print(json.dumps(run(Path(argv[1])), sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
