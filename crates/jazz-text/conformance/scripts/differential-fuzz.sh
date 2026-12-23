#!/usr/bin/env bash
# Native-versus-WASM differential fuzz of the jazz-text merge.
#
#   differential-fuzz.sh [SECONDS] [SEED] [BATCHES]
#
# Builds text-merge-fuzz natively and for wasm32-wasip1 (run under Node's
# WASI), then runs batches of random edit scripts through both with the same
# seeds until SECONDS have passed (or, given BATCHES, exactly that many
# batches, so a rerun covers the same cases), diffing the per-case digests. A difference
# prints the seed and case index; replay it with
#   text-merge-fuzz SEED CASES MAX_TOKENS MAX_EDITS --show INDEX
# on each side. Also checks the frozen corpus on the WASM build.
set -euo pipefail
seconds="${1:-60}"
seed="${2:-$(date +%s)}"
max_batches="${3:-}"
root="$(cd "$(dirname "$0")/../../../.." && pwd)"
cd "$root"
cargo build --release -p jazz-text-conformance --bins
cargo build --release -p jazz-text-conformance --bins --target wasm32-wasip1
native="$root/target/release/text-merge-fuzz"
wasm="$root/target/wasm32-wasip1/release/text-merge-fuzz.wasm"
runner="$root/crates/jazz-text/conformance/scripts/run-wasi.mjs"
node --no-warnings "$runner" "$root/target/wasm32-wasip1/release/text-merge-corpus.wasm" check \
  "$root/crates/jazz-text/fixtures/text_merge_vectors_v1.json"
work="$(mktemp -d)"
deadline=$((SECONDS + seconds))
batches=0
cases=0
batch_seed="$seed"
shape=()
# A crash or trap on either side (a WASM stack overflow, a panic) says what
# to replay.
trap 'echo "FAILED: seed $batch_seed, shape ${shape[*]:-}, after $batches batches (base seed $seed)"' ERR
# Shapes: many small values, and fewer long, heavily edited ones.
shapes=("2000 40 6" "300 600 30" "20 4000 120")
while ((SECONDS < deadline)) && [[ -z "$max_batches" || $batches -lt $max_batches ]]; do
  shape=(${shapes[$((batches % ${#shapes[@]}))]})
  batch_seed=$((seed + batches))
  "$native" "$batch_seed" "${shape[@]}" >"$work/native.txt"
  node --no-warnings "$runner" "$wasm" "$batch_seed" "${shape[@]}" >"$work/wasm.txt"
  if ! diff -q "$work/native.txt" "$work/wasm.txt" >/dev/null; then
    echo "DIVERGENCE: seed $batch_seed, shape ${shape[*]}"
    diff "$work/native.txt" "$work/wasm.txt" | head -20
    exit 1
  fi
  batches=$((batches + 1))
  cases=$((cases + shape[0]))
done
echo "native and WASM agree: $cases cases in $batches batches from seed $seed"
