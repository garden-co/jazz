#!/usr/bin/env bash
# jazz-ffi's as_of test runs this with JAZZ_AS_OF_TEST_FIXTURE set (a show
# and the time before its edit, on a live server): jazz-kotlin's historical
# read test reads it through the Kotlin bindings on the JVM.
# dev/scripts/test-kotlin.sh starts it, with the Kotlin toolchain on PATH.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../../.."
: "${JAZZ_AS_OF_TEST_FIXTURE:?run by the as_of test of jazz-ffi}"
# --rerun: the fixture is new each time, but not a task input Gradle sees.
gradle --no-daemon --console=plain -p packages/jazz-kotlin jvmTest \
  --tests 'tools.jazz.AsOfTest' --rerun
# The test returns early without the fixture: check it ran with it.
report=packages/jazz-kotlin/build/test-results/jvmTest/TEST-tools.jazz.AsOfTest.xml
grep -q 'testcase name="reads_the_show_before_its_edit' "${report}"
