#!/usr/bin/env bash
# Usage: run.sh <jazz-rivet binary>   (deps of this dir decide the createJazz version and the Rivet engine)
# Starts the binary as the docs do (it runs a local engine), waits for the `jazz` actor, runs smoke.ts, restarts
# the runner on the same storage and reads the data back. Prints PASS/FAIL lines. Ports: engine 8650 (+1, +10).
cd "$(dirname "$0")"; BIN=$1; PORT=8650; ENDPOINT=http://127.0.0.1:$PORT
export JAZZ_CORE_SECRET=rivet-$(node -p 'require("crypto").randomUUID()') KEY=$(node -p 'require("crypto").randomUUID()') OWNER=$(node -p 'require("crypto").randomUUID()')
export JAZZ_RIVET_ENDPOINT=$ENDPOINT
ENGINE=$(node --input-type=module -e 'import { getEnginePath } from "@rivetkit/engine-cli"; console.log(getEnginePath())') || { echo "FAIL rivet engine binary (@rivetkit/engine-cli)"; exit 1; }
STORAGE=$PWD/storage; rm -rf "$STORAGE"; mkdir -p "$STORAGE"
runner=
start() { # $1: log
  setsid env -C "$STORAGE" RIVET_ENGINE_BINARY_PATH="$ENGINE" RIVET_RUN_ENGINE_PORT=$PORT RIVETKIT_STORAGE_PATH="$STORAGE" \
    "$BIN" > "$PWD/$1" 2>&1 < /dev/null & runner=$!
  local i; for i in $(seq 120); do
    curl -sf -H 'authorization: Bearer default' "$ENDPOINT/actors/names?namespace=default" 2>/dev/null | grep -q '"jazz"' && return 0
    kill -0 $runner 2>/dev/null || return 1; sleep 1
  done; return 1; }
stop() { [ -n "$runner" ] || return 0; kill -TERM -- "-$runner" 2>/dev/null || kill -TERM "$runner"; local i; for i in $(seq 30); do kill -0 "$runner" 2>/dev/null || break; sleep 1; done
  kill -KILL -- "-$runner" 2>/dev/null; wait "$runner" 2>/dev/null; runner=; }
trap stop EXIT
engine_logs() { tail -n 20 runner*.log; find "$STORAGE" -path '*logs*' -type f -exec tail -n 20 {} + 2>/dev/null; }
rc=0
# smoke.ts prints a FAIL line for what it catches; a crash or a hang must too (the verdict reads lines, not exit codes).
smoke_failed() { [ "$2" = 124 ] && echo "FAIL rivet smoke ($1) timed out after 120 s" || echo "FAIL rivet smoke ($1) exited $2"; rc=1; }
start runner.log && echo "PASS jazz-rivet starts the engine and registers the jazz actor" || { echo "FAIL jazz-rivet didn't register the jazz actor in 120 s"; engine_logs; exit 1; }
PHASE=write timeout 120 npx tsx smoke.ts || smoke_failed write $?
stop
start runner2.log && echo "PASS jazz-rivet restarts on the same storage" || { echo "FAIL jazz-rivet didn't come back on the same storage"; engine_logs; exit 1; }
PHASE=reopen timeout 120 npx tsx smoke.ts || smoke_failed reopen $?
[ $rc = 0 ] || engine_logs
exit $rc
