#!/usr/bin/env bash
# Exercise the published entrypoint with a real local Rivet engine and a custom Node CMD.
set -euo pipefail
image=${1:?image tag required}
work=$(mktemp -d)
container=
cleanup() {
  if [[ -n "$container" ]]; then docker rm -f "$container" >/dev/null; fi
  rm -rf "$work"
}
trap cleanup EXIT
# Install the matching Linux engine outside the image, as a local deployment would.
docker run --rm --platform linux/amd64 --entrypoint sh -v "$work:/deps" -w /tmp "$image" -ec '
  mkdir engine && cd engine
  npm install --no-audit --no-fund @rivetkit/engine-cli@3.1.1
  cp "$(node -p '\''require("@rivetkit/engine-cli").getEnginePath()'\'')" /deps/rivet-engine'
container=$(docker run -d --platform linux/amd64 -v "$work:/deps:ro" \
  -e RIVET_ENGINE_BINARY_PATH=/deps/rivet-engine \
  -e JAZZ_CORE_SECRET=jazz-rivet-base-image-smoke-test-secret "$image" \
  node -e 'require("node:http").createServer((req,res) => res.end(process.argv[1])).listen(3000);
    process.on("SIGTERM", () => { console.log("backend received SIGTERM"); process.exit(0); });' 'custom backend')
docker exec "$container" node --input-type=module -e '
  for (let i = 0; i < 120; i++) {
    try {
      const actors = await fetch("http://127.0.0.1:6420/actors/names?namespace=default", {headers:{authorization:"Bearer default"}});
      const backend = await fetch("http://127.0.0.1:3000");
      if (actors.ok && (await actors.text()).includes("\"jazz\"") && (await backend.text()) === "custom backend") process.exit(0);
    } catch {}
    await new Promise(resolve => setTimeout(resolve, 1000));
  }
  process.exit(1);' || { docker logs "$container"; exit 1; }
docker stop -t 30 "$container" >/dev/null
test "$(docker wait "$container")" = 0
docker logs "$container" 2>&1 | grep -F 'backend received SIGTERM'
