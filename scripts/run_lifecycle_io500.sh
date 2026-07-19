#!/usr/bin/env bash

set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
exec python3 "$ROOT/scripts/run_lifecycle_io500.py" "$@"
