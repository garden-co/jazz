#!/usr/bin/env bash
# jazz-ffi's as_of test runs this with JAZZ_AS_OF_TEST_FIXTURE set (a show
# and the time before its edit, on a live server): jazz-kotlin's historical
# read test reads it through the Kotlin bindings on the JVM.
# dev/scripts/test-kotlin.sh starts it, with the Kotlin toolchain on PATH.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../../.."
: "${JAZZ_AS_OF_TEST_FIXTURE:?run by the as_of test of jazz-ffi}"
# The test returns early without the fixture, and passes. It writes this
# file only after reading the show's venue before the edit (Main Hall) and
# after it (Annex): a pass without it proves nothing.
proof="$(mktemp)"
rm -f "${proof}"
trap 'rm -f "${proof}"' EXIT
# --rerun: the fixture is new each time, but not a task input Gradle sees.
JAZZ_AS_OF_TEST_PROOF="${proof}" \
  gradle --no-daemon --console=plain -p packages/jazz-kotlin jvmTest \
  --tests 'tools.jazz.AsOfTest' --rerun
# The fixture is serde_json's compact output (in the app's escaped JSON,
# "id" appears only as \"id\").
[[ "${JAZZ_AS_OF_TEST_FIXTURE}" =~ \"id\":\"([^\"]+)\" ]] && id="${BASH_REMATCH[1]}"
[[ "${JAZZ_AS_OF_TEST_FIXTURE}" =~ \"before\":([0-9]+) ]] && before="${BASH_REMATCH[1]}"
: "${id:?no id in the fixture}" "${before:?no before in the fixture}"
expected="${id} ${before} Main Hall -> Annex"
if [[ ! -f "${proof}" ]]; then
  echo "AsOfTest passed without reading the past: no proof at ${proof}" >&2
  exit 1
fi
if [[ "$(cat "${proof}")" != "${expected}" ]]; then
  echo "AsOfTest read '$(cat "${proof}")', expected '${expected}'" >&2
  exit 1
fi
echo "AsOfTest read ${id} as of ${before}: Main Hall, then Annex"
