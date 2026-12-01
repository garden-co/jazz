#!/bin/bash
# The start script jazz-tools 2.0.0-beta.6 writes for a vercel() core, as released
# (startScript() of the published package, placeholders @@…@@ for its
# arguments and the test root). Kept to test what released start scripts do
# on a Drive a handover retired.
# Written by jazz-tools' vercel() store for each server start.
set -euo pipefail
# The function names each start by its script's file name, and trusts only
# an error file that names one of its own starts (never a stale one).
start_id=$(basename "$0" .sh)
rm -f "$0"
data='@@ROOT@@/data'
run='@@ROOT@@/tmp'
# Starts are serialized; the server itself runs without the lock.
exec 9>"$run/jazz.lock"
flock 9
# Version order: GNU sort -V with every "-" as "~" sorts a prerelease
# before what it is a prerelease of, at any depth (alpha.64-rc.1 before
# alpha.64 before the release), as newerVersion does in TypeScript.
newer() {
  [ "$1" != "$2" ] && [ "$(printf '%s\n%s\n' "${1//-/\~}" "${2//-/\~}" | sort -V | tail -1)" = "${1//-/\~}" ]
}
version='@@VERSION@@'
trust='@@ISSUER@@ @@AUDIENCE@@ @@SUBJECT@@'
# A start that gives up says why in this version's error file, which the
# function reads and reports instead of waiting for a server that won't
# come: "<start id> permanent: …" when retrying can't help (the function then stops
# the Sandbox), "<start id> transient: …" when a later start may succeed.
error_file="$run/jazz-$version.error"
rm -f "$error_file"
fail() {
  echo "jazz: $2" >&2
  printf '%s %s: %s\n' "$start_id" "$1" "$2" > "$error_file"
  exit 1
}
trap 'fail transient "the start script failed at line $LINENO"' ERR
# The first start pins the workload this core trusts; a start for another
# workload never retargets it.
pinned=$(cat "$data/trust" 2>/dev/null || true)
if [ -n "$pinned" ] && [ "$pinned" != "$trust" ]; then
  fail permanent "this core trusts $pinned; not retargeting it to $trust (to re-pin after a rename, delete $data/trust)"
fi
[ -n "$pinned" ] || { printf '%s\n' "$trust" > "$data/trust.tmp" && mv "$data/trust.tmp" "$data/trust"; }
highest=$(cat "$data/version" 2>/dev/null || true)
if [ -n "$highest" ] && newer "$highest" "$version"; then
  # A newer deployment owns this Drive: run its core, never ours.
  if [ ! -s "$data/bin/jazz-napi-$highest.node" ]; then
    fail permanent "$highest owns this Drive but its core is missing; not starting $version"
  fi
  version=$highest
fi
addon=$data/bin/jazz-napi-$version.node
# Fetch before stopping anything, so a failed download leaves the old core up.
if [ ! -s "$addon" ]; then
  mkdir -p "$data/bin"
  url='@@TARBALL_URL@@'
  rm -f "$run/download.kind"
  if ! node -e 'const [url, kindFile] = process.argv.slice(1); const fail = (kind, why) => { require('\''node:fs'\'').writeFileSync(kindFile, kind); console.error(why); process.exit(1); }; fetch(url).then(async (r) => { if (!r.ok) return fail(r.status >= 400 && r.status < 500 && ![408, 425, 429].includes(r.status) ? '\''permanent'\'' : '\''transient'\'', '\''HTTP '\'' + r.status); process.stdout.write(Buffer.from(await r.arrayBuffer())); }).catch((e) => fail('\''transient'\'', e.message + (e.cause ? '\'': '\'' + (e.cause.code || e.cause.message) : '\'''\'')));' "$url" "$run/download.kind" 2>"$run/download.err" \
    | tar xz -O package/jazz-napi.linux-x64-gnu.node 2>>"$run/download.err" > "$addon.tmp"; then
    rm -f "$addon.tmp"
    # No kind: the download arrived but isn't the core's tarball.
    fail "$(cat "$run/download.kind" 2>/dev/null || echo permanent)" "could not download the core for $version from $url ($(head -c 300 "$run/download.err" | tr '\n' ' ')); set vercel({ coreTarballUrl }) to a tarball of @garden-co/jazz-napi-linux-x64-gnu for this version"
  fi
  [ -s "$addon.tmp" ] || fail permanent "the core download for $version from $url was empty"
  mv "$addon.tmp" "$addon"
fi
# The pid file may be stale (a resumed snapshot): trust it only if that
# process runs one of our cores. Its stderr is silenced before the input
# redirect, which fails for a missing pid file or a process that is gone.
pid=$(cat "$run/jazz.pid" 2>/dev/null || true)
cmdline=$(tr '\0' ' ' 2>/dev/null < "/proc/$pid/cmdline" || true)
if [ -n "$pid" ] && [[ "$cmdline" == *"$data/bin/jazz-napi-"* ]]; then
  [ "$(cat "$run/jazz.version" 2>/dev/null)" = "$version" ] && exit 0
  kill -TERM "$pid" 2>/dev/null || true
  for _ in $(seq 150); do kill -0 "$pid" 2>/dev/null || break; sleep 0.2; done
  kill -KILL "$pid" 2>/dev/null || true
fi
if [ ! -s "$data/app-id" ]; then
  app_id=$(cat /proc/sys/kernel/random/uuid)
  printf '%s\n' "$app_id" > "$data/app-id.tmp" && mv "$data/app-id.tmp" "$data/app-id"
fi
app_id=$(cat "$data/app-id")
export NODE_ENV=production
mkdir -p "$data/store"
printf '%s\n' "$version" > "$data/version.tmp" && mv "$data/version.tmp" "$data/version"
# Older cores are never started again (see above).
find "$data/bin" -name 'jazz-napi-*' ! -name "jazz-napi-$version.node" -delete
printf '%s\n' "$version" > "$run/jazz.version"
echo $$ > "$run/jazz.pid"
# When the core launched, for coreStateScript: a large store takes a while to open.
date +%s > "$run/jazz.launched"
exec 9>&-
# The core admits only the deploying function's own workload.
# Large values stay in its SQLite file (they can move to Vercel Blob or S3 later).
exec node -e 'const [addon, appId, options] = process.argv.slice(1); let core; let stopping = false; for (const signal of ['\''SIGTERM'\'', '\''SIGINT'\'']) process.once(signal, () => { console.error(new Date().toISOString() + '\'' jazz: '\'' + signal + '\'' '\'' + Math.round(process.uptime()) + '\'' s after the core launched; asking it to stop (a core still opening its store stops once it has opened)'\''); stopping = true; core?.stop(); }); core = require(addon).serveCore({ ...JSON.parse(options), appId }); if (stopping) core.stop(); core.closed().then(() => process.exit(0), (error) => { console.error(error); process.exit(1); });' "$addon" "$app_id" '{"port":1625,"dataDir":"@@ROOT@@/data/store","blobs":{"kind":"sqlite"},"trustedWorkload":{"issuer":"@@ISSUER@@","audience":"@@AUDIENCE@@","subject":"@@SUBJECT@@"}}'
