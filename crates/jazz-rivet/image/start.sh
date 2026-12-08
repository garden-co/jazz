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
wait -n -p exited
status=$?
if [[ "${exited:-}" == "$core" ]]; then name="the Jazz core"; else name="the backend"; fi
echo "start-jazz: ${name} exited with status ${status}; stopping the other process." >&2
shutdown
# Either process exiting on its own stops a long-running service: never
# report that as success, so restart policies (on-failure) bring it back.
if (( status == 0 )); then status=1; fi
exit "$status"
