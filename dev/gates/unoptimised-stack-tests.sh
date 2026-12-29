#!/usr/bin/env bash
# The tests that show how much stack SQLite and other third-party code take,
# with that code unoptimised.
#
# People who build their own Rust app with Jazz in development mode get this
# build, and unoptimised code usually takes more stack. Dev and test builds
# here may optimise third-party crates, so the normal test jobs can pass where
# such an app overflows. The cryptography crates and sqlite-wasm-rs keep the
# level Cargo.toml names for them.
#
# Two builds: three of the seven tests exist only with durable-object-limits,
# one only without it. The two that exist in both run in both, because their
# rules can compile to different SQL.
#
# The Rivet test needs the workspace's npm packages, or
# RIVET_ENGINE_BINARY_PATH.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

export RUST_MIN_STACK="${RUST_MIN_STACK:-4194304}"
log="$(mktemp)"
trap 'rm -f "$log"' EXIT

# run_exactly CARGO-ARGS... -- TEST...: all the tests named must run and pass.
# Nextest alone accepts a name that matches nothing beside others that match.
run_exactly() {
  local args=() filter="" count=0
  while [[ "$1" != "--" ]]; do
    args+=("$1")
    shift
  done
  shift
  for name in "$@"; do
    filter+="${filter:+ | }test(=$name)"
    count=$((count + 1))
  done
  cargo nextest run --locked --no-fail-fast --retries 0 --color never \
    --config 'profile.dev.package."*".opt-level=0' \
    "${args[@]}" -E "$filter" 2>&1 | tee "$log"
  if ! grep -qE "Summary .* $count tests run: $count passed" "$log"; then
    echo "expected exactly these $count tests to run and pass: $*" >&2
    echo "If one was renamed or moved, update $0." >&2
    exit 1
  fi
}

run_exactly -p jazz-core --test integration -p jazz-rivet --bins -- \
  past_rules::rules_over_past_rows_show_the_same \
  past_rules::rules_over_past_parents_show_the_same \
  past_rules::a_long_rule_is_compiled_once_without_managed_storage \
  storage::tests::jazz_db_operations_on_actor_sqlite

run_exactly -p jazz-core --features durable-object-limits --test integration -- \
  past_rules::rules_over_past_rows_show_the_same \
  past_rules::rules_over_past_parents_show_the_same \
  past_rules::a_rule_near_the_longest_statement_keeps_fitting \
  past_rules::a_long_rule_that_follows_parents_keeps_fitting \
  past_rules::a_large_rule_that_follows_parents_keeps_fitting
