#!/usr/bin/env bash
# rivet: the RC's jazz-rivet, as release-artifacts built it from the packaged crates (`cargo install --locked` from
# the .crate files, dev/scripts/install-packaged-crate.mjs), runs the jazz actor for rivet() on the RC tarballs.
# The app is t10's (schema, permissions, generated bindings).
. "$(dirname "$0")/lib.sh"
body() { local W=$AG/.work/rivet BIN=$AG_TGZ/jazz-rivet-linux-x64
  [ -s "$BIN" ] || { echo "FAIL rivet: missing jazz-rivet-linux-x64"; return 1; }
  chmod +x "$BIN"; rm -rf "$W"; cp -r "$AG/rivet" "$W" && cd "$W" || { echo "FAIL rivet setup: copy to $W"; return; }
  cp -r "$AG/t10/schema.ts" "$AG/t10/jazz.app.json" "$AG/t10/jazz.permissions.json" "$AG/t10/jazz.generated.ts" "$AG/t10/migrations" . \
    || { echo "FAIL rivet setup: t10's app files"; return; }
  use_rc_pnpm || return
  npx jazz-tools generate > gen.log 2>&1 || { echo "FAIL rivet generate"; tail -5 gen.log; }
  if [ "${CI:-}" = true ]; then
    docker run --rm --platform linux/amd64 -v "$W:$W" -w "$W" -v "$BIN:/usr/local/bin/jazz-rivet:ro" \
      node:24-bookworm-slim bash -ec 'apt-get update -qq && apt-get install -y -qq --no-install-recommends curl ca-certificates && ./run.sh /usr/local/bin/jazz-rivet' || echo "FAIL rivet Bookworm smoke"
  else
    ./run.sh "$BIN" || echo "FAIL rivet smoke"
  fi; }
ag_job rivet body
