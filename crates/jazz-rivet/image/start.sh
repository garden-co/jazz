#!/usr/bin/env bash
if (( $# == 0 )); then
  echo "Set CMD to your backend's start command." >&2
  exit 64
fi

# Give each command its own process group so a package script's children
# receive shutdown signals too.
set -m
shutdown() {
  trap '' TERM INT
  for pid in "${core:-}" "${backend:-}"; do
    if [[ -n "$pid" ]]; then kill -TERM -- "-$pid" 2>/dev/null || true; fi
  done
  wait
}
trap 'shutdown; exit 0' TERM INT
jazz-rivet &
core=$!
"$@" &
backend=$!
wait -n
status=$?
shutdown
exit "$status"
