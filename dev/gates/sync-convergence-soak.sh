#!/usr/bin/env bash
# The nightly sync soak: 100 seeds of concurrent writes from several clients,
# each of which must end with exactly the server's rows. Regular CI runs the
# same test on 8 other seeds. Every seed runs on its own, with its own time
# limit, and a failing one doesn't stop the rest.
#
#   dev/gates/sync-convergence-soak.sh [seed...]   (default: all 100)
#
# JAZZ_SOAK_COMMITS (200): random writes per seed.
# JAZZ_SOAK_SEED_SECONDS (80): time limit per seed.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

test_name="sync_differential::clients_converge_on_the_servers_truth_under_concurrent_writes"
cargo_args=(test -p jazz-core --no-default-features
  --features testing,transport-compression-zstd --test integration)
export JAZZ_COMMIT_COUNT="${JAZZ_SOAK_COMMITS:-200}"
seconds="${JAZZ_SOAK_SEED_SECONDS:-80}"

if (($#)); then
  seeds=("$@")
else
  # Seeds that found bugs before, then an even spread.
  seeds=(11 29 47 83 32676 40595 2234158 3715011 4372288)
  for ((i = 0; i < 91; i++)); do seeds+=($((1000 + i * 7919))); done
fi

binary="$(cargo "${cargo_args[@]}" --no-run --message-format=json | node -e '
  const lines = require("node:fs").readFileSync(0, "utf8").split("\n").filter((l) => l.startsWith("{"));
  const built = lines.map(JSON.parse).find((m) => m.reason === "compiler-artifact" && m.target.name === "integration" && m.executable);
  if (!built) throw new Error("cargo built no integration test");
  console.log(built.executable);
')"
logs="$(mktemp -d)"
trap 'rm -rf "$logs"' EXIT

run_seed() {
  local status=0
  JAZZ_SEED="$1" timeout --kill-after=10 "$seconds" \
    "$binary" "$test_name" --exact > "$logs/$1.log" 2>&1 || status=$?
  # A filter that matches nothing passes with "0 passed".
  if ((status == 0)) && ! grep -q "^test result: ok. 1 passed" "$logs/$1.log"; then status=no-test; fi
  echo "$status" > "$logs/$1.status"
}
export -f run_seed
export binary logs seconds test_name
printf '%s\n' "${seeds[@]}" | (cd crates/jazz && xargs -P "$(nproc)" -I{} bash -c 'run_seed {}')

failed=0
for seed in "${seeds[@]}"; do
  status="$(cat "$logs/$seed.status")"
  [[ "$status" == 0 ]] && continue
  failed=$((failed + 1))
  [[ "$status" == 124 || "$status" == 137 ]] && status="timed out after ${seconds} s"
  echo "::error::seed ${seed} failed (${status}). Run it again: dev/gates/sync-convergence-soak.sh ${seed}"
  echo "::group::Log of seed ${seed}"
  tail -n 200 "$logs/$seed.log"
  echo "::endgroup::"
done
echo "Sync soak: ${failed} of ${#seeds[@]} seeds failed, ${JAZZ_COMMIT_COUNT} writes each"
((failed == 0))
