#!/usr/bin/env bash
# `pod install` for CI, robust against a slow or stalled download.
#
#   pod-install-retrying.sh <maven-mirror-dir>   (run in the ios/ directory)
#
# React Native's podspecs curl their prebuilt tarballs (Hermes,
# ReactNativeDependencies, ReactNativeCore; debug and release) from Maven
# Central with no retry or timeout, and CocoaPods downloads the debug ones
# again as the pods' sources; repo1.maven.org regularly stalls on them on
# macOS runners. So:
#   - <maven-mirror-dir> holds those tarballs, fetched and verified by
#     rn-ios-maven-mirror.sh (the rn-ios-maven-mirror action); this serves it
#     on localhost and points React Native's ENTERPRISE_REPOSITORY at it, so
#     no tarball comes from Maven during pod install, and fails if React
#     Native asked it for one it does not hold;
#   - every curl that pod install starts (React Native's and CocoaPods' own)
#     gives up on a transfer slower than 100 kB/s for 20 s and retries it;
#   - pod install itself gets three attempts of at most POD_INSTALL_TIMEOUT
#     seconds (default 300) each.
set -euo pipefail

mirror=${1:?usage: pod-install-retrying.sh <maven-mirror-dir>}
timeout_seconds=${POD_INSTALL_TIMEOUT:-300}
# Fixed, so the CocoaPods download cache keeps matching the pods' sources.
port=${RN_MAVEN_MIRROR_PORT:-18765}

if ! compgen -G "$mirror/com/facebook/react/react-native-artifacts/*/*.tar.gz" >/dev/null; then
  echo "::error::$mirror holds no React Native tarballs: run the rn-ios-maven-mirror action first" >&2
  exit 1
fi

server_log=$(mktemp)
python3 -u -m http.server "$port" --bind 127.0.0.1 --directory "$mirror" >"$server_log" 2>&1 &
server_pid=$!
trap 'kill "$server_pid" 2>/dev/null || true' EXIT
for _ in $(seq 50); do
  curl -fsS -o /dev/null "http://127.0.0.1:$port/" 2>/dev/null && break
  kill -0 "$server_pid" 2>/dev/null || { cat "$server_log" >&2; exit 1; }
  sleep 0.2
done
export ENTERPRISE_REPOSITORY="http://127.0.0.1:$port"
echo "[pod-install-retrying] serving React Native's Maven tarballs from $mirror at $ENTERPRISE_REPOSITORY"

curl_home=$(mktemp -d)
cat >"$curl_home/.curlrc" <<'CURLRC'
connect-timeout = 20
speed-limit = 100000
speed-time = 20
retry = 3
retry-all-errors
retry-delay = 5
CURLRC
export CURL_HOME="$curl_home"

for attempt in 1 2 3; do
  # perl's alarm survives exec: a stalled pod install is killed, not waited on.
  if perl -e 'alarm shift; exec @ARGV' "$timeout_seconds" pod install; then
    break
  fi
  if ((attempt == 3)); then
    echo "pod install failed three times" >&2
    exit 1
  fi
  echo "::warning::pod install attempt ${attempt} failed or exceeded ${timeout_seconds}s; retrying"
  sleep $((attempt * 15))
done

echo "[pod-install-retrying] requests served by the local mirror:"
grep -E '"(GET|HEAD) ' "$server_log" | sed -E 's/^.*"(GET|HEAD) ([^ ]*) [^"]*" ([0-9]+).*$/  \3 \1 \2/' | sort | uniq -c
# A tarball React Native looked for and did not find here makes it build
# that dependency from source (or from GitHub main, for Hermes) instead.
if grep -qE '"(GET|HEAD) [^"]*" 404' "$server_log"; then
  echo "::error::React Native asked the local Maven mirror for a tarball it does not hold; add it to rn-ios-maven-mirror.sh" >&2
  exit 1
fi
