#!/usr/bin/env bash
# jazz-ffi's as_of test runs this with JAZZ_AS_OF_TEST_FIXTURE set (a show
# and the time before its edit, on a live server): jazz-go's historical
# read test reads it through the Go bindings. go-bindings.sh starts it.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../../../packages/jazz-go"
: "${JAZZ_AS_OF_TEST_FIXTURE:?run by the as_of test of jazz-ffi}"
test_name=TestReadsShowBeforeEdit
out="$(CGO_ENABLED=0 go test -count=1 -v -run "^${test_name}\$" . 2>&1)" || {
  echo "${out}"
  exit 1
}
echo "${out}"
# A skip would pass: the test must have run.
grep -q -- "--- PASS: ${test_name}" <<<"${out}"
