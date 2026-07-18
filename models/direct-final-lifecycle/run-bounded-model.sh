#!/usr/bin/env bash
set -euo pipefail

model_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
cd "$model_dir"

if [[ -n "${DOTNET_BIN:-}" ]]; then
  dotnet_bin=$DOTNET_BIN
elif command -v dotnet >/dev/null 2>&1; then
  dotnet_bin=$(command -v dotnet)
else
  echo "dotnet was not found; set DOTNET_BIN to an official .NET 8 SDK binary" >&2
  exit 2
fi

if [[ ! -x "$dotnet_bin" ]]; then
  echo "DOTNET_BIN is not executable: $dotnet_bin" >&2
  exit 2
fi

run_id=${LIFECYCLE_MODEL_RUN_ID:-bounded-model-$(date -u +%Y%m%dT%H%M%SZ)}
output_root=${LIFECYCLE_MODEL_OUTPUT_ROOT:-$model_dir/artifacts/$run_id}
mkdir -p "$output_root"

source_root=$(git -C "$model_dir" rev-parse --show-toplevel)
source_commit=$(git -C "$source_root" rev-parse HEAD)
model_relative=${model_dir#"$source_root"/}
model_status=$(git -C "$source_root" status --porcelain -- "$model_relative")
if [[ -n "$model_status" ]]; then
  echo "bounded lifecycle evidence requires a clean committed model; dirty paths:" >&2
  printf '%s\n' "$model_status" >&2
  exit 2
fi
printf '%s\n' \
  "source_commit=$source_commit" \
  "model_path=$model_relative" \
  "model_dirty=false" \
  >"$output_root/source.txt"

export DOTNET_CLI_HOME=${DOTNET_CLI_HOME:-$output_root/dotnet-home}
export NUGET_PACKAGES=${NUGET_PACKAGES:-$output_root/nuget}
export DOTNET_CLI_TELEMETRY_OPTOUT=1
export DOTNET_NOLOGO=1

p_tool=("$dotnet_bin" tool run p --)
dll=PGenerated/CSharp/net8.0/DirectFinalLifecycle.dll

"$dotnet_bin" --version | tee "$output_root/dotnet-version.txt"
"$dotnet_bin" tool restore | tee "$output_root/tool-restore.log"
"${p_tool[@]}" compile | tee "$output_root/compile.log"
"${p_tool[@]}" check "$dll" --list-tests | tee "$output_root/test-list.txt"
python3 -m unittest discover -s scripts -p 'test_*.py' -v \
  | tee "$output_root/normalizer-tests.log"

positive_tests=(
  tcConcurrentLostReply
  tcRangeConflict
  tcCrashCommittedRecovery
  tcCrashUncertainRecovery
  tcPersistFailureReclaim
  tcAbortAndClientDeath
  tcDestructiveStaleStore
)
positive_seeds=(51011 51012 51013 51014 51015 51016 51017)

for index in "${!positive_tests[@]}"; do
  testcase=${positive_tests[$index]}
  seed=${positive_seeds[$index]}
  testcase_dir=$output_root/positive/$testcase
  mkdir -p "$testcase_dir"
  "${p_tool[@]}" check "$dll" \
    --testcase "$testcase" \
    --schedules 100 \
    --max-steps 10000 \
    --fail-on-maxsteps \
    --sch-pos \
    --seed "$seed" \
    --outdir "$testcase_dir/checker" \
    | tee "$testcase_dir/checker.log"
done

mutant_dir=$output_root/negative/tcPublishBeforePersistMutant
mkdir -p "$mutant_dir"
set +e
"${p_tool[@]}" check "$dll" \
  --testcase tcPublishBeforePersistMutant \
  --schedules 1 \
  --max-steps 10000 \
  --fail-on-maxsteps \
  --sch-pos \
  --seed 51999 \
  --outdir "$mutant_dir/checker" \
  >"$mutant_dir/checker.log" 2>&1
mutant_status=$?
set -e
if [[ $mutant_status -eq 0 ]]; then
  echo "negative control unexpectedly passed" >&2
  exit 1
fi

bug_log=$(find "$mutant_dir/checker" -name 'DirectFinalLifecycle_*_*.txt' -print -quit)
schedule=$(find "$mutant_dir/checker" -name '*.schedule' -print -quit)
if [[ -z "$bug_log" || -z "$schedule" ]]; then
  echo "negative control did not emit a P bug log and replay schedule" >&2
  exit 1
fi

python3 scripts/normalize_counterexample.py \
  "$bug_log" "$mutant_dir/minimal-counterexample.jsonl" \
  | tee "$mutant_dir/normalizer-summary.json"

"${p_tool[@]}" check "$dll" \
  --testcase tcPublishBeforePersistMutant \
  --replay "$schedule" \
  --outdir "$mutant_dir/replay" \
  >"$mutant_dir/replay.log" 2>&1
if ! grep -q 'publish transition occurred before persist' "$bug_log"; then
  echo "negative control failed for an unexpected invariant" >&2
  exit 1
fi
if ! grep -q 'Reproduced 1 bug' "$mutant_dir/replay.log"; then
  echo "negative control schedule was not reproduced" >&2
  exit 1
fi

printf '%s\n' \
  "bounded_model_status=PASS" \
  "positive_tests=${#positive_tests[@]}" \
  "schedules_per_positive_test=100" \
  "mutant=REJECTED" \
  "replay=REJECTED_SAME_INVARIANT" \
  "source_commit=$source_commit" \
  "result_bundle=$output_root" \
  | tee "$output_root/result.txt"

python3 - "$output_root" <<'PY'
import hashlib
import pathlib
import sys

root = pathlib.Path(sys.argv[1])
with (root / "SHA256SUMS").open("w", encoding="utf-8", newline="\n") as output:
    for candidate in sorted(root.rglob("*")):
        if not candidate.is_file() or candidate.name == "SHA256SUMS":
            continue
        digest = hashlib.sha256(candidate.read_bytes()).hexdigest()
        output.write(f"{digest}  {candidate.relative_to(root)}\n")
PY
