#!/usr/bin/env bash
# fetch-verified.sh <sha256> <output> <url> [mirror-url...]
#
# Downloads a pinned toolchain or library file, checks it against its
# sha256 and only then moves it to <output>. A download is a read, not a
# test: each URL is retried with exponential backoff on any failure (curl's
# --retry-all-errors, so a transient 404 or 5xx from a CDN counts too), then
# the next URL is tried. Each attempt writes to a fresh temporary file beside
# <output>, so a partial or corrupt download is never kept or reused.
set -euo pipefail

if [[ $# -lt 3 ]]; then
  echo "usage: $0 <sha256> <output> <url> [mirror-url...]" >&2
  exit 64
fi
sha256="$1"
output="$2"
shift 2

mkdir -p "$(dirname "${output}")"
part="$(mktemp "${output}.XXXXXX.part")"
trap 'rm -f "${part}"' EXIT

for url in "$@"; do
  if curl --fail --location --silent --show-error \
    --connect-timeout 20 --retry 5 --retry-all-errors \
    --output "${part}" "${url}"; then
    if echo "${sha256}  ${part}" | sha256sum --check --strict --status; then
      mv -f "${part}" "${output}"
      exit 0
    fi
    echo "fetch-verified: ${url} does not match sha256 ${sha256}" >&2
  else
    echo "fetch-verified: download of ${url} failed after retries" >&2
  fi
done
echo "fetch-verified: no source gave $(basename "${output}") with sha256 ${sha256}" >&2
exit 1
