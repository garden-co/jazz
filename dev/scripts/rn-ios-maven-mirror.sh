#!/usr/bin/env bash
# A local Maven mirror of React Native's prebuilt iOS tarballs, for CI.
#
#   rn-ios-maven-mirror.sh <mirror-dir> <react-native-version>
#
# React Native's podspecs fetch ReactNativeDependencies, ReactNativeCore
# (React-Core-prebuilt) and Hermes, debug and release, from Maven Central, and
# CocoaPods downloads the debug ones a second time as the pods' sources. On
# macOS runners repo1.maven.org regularly stalls on these (curl (28) "Operation
# too slow", then SIGALRM in pod install). So this fetches them once, ahead of
# pod install, into <mirror-dir> laid out like a Maven repository:
#   - a tarball already in <mirror-dir> (from the Actions cache) is kept if it
#     matches Maven Central's published SHA-1;
#   - otherwise it is downloaded with resume, alternating between Maven
#     Central and Google's mirror of it, and checked against that SHA-1.
# pod-install-retrying.sh then serves <mirror-dir> on localhost and points
# React Native at it through ENTERPRISE_REPOSITORY, React Native's own setting
# for a Maven mirror.
set -euo pipefail

mirror=${1:?usage: rn-ios-maven-mirror.sh <mirror-dir> <react-native-version>}
version=${2:?usage: rn-ios-maven-mirror.sh <mirror-dir> <react-native-version>}
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-rc\.[0-9]+)?$ ]] || {
  echo "unexpected React Native version: $version" >&2
  exit 1
}

sources=(
  https://repo1.maven.org/maven2
  https://maven-central.storage-download.googleapis.com/maven2
)
# Everything React Native resolves through ENTERPRISE_REPOSITORY: a tarball
# missing here would make it fall back to building from source (and
# pod-install-retrying.sh fails on the 404). On React Native 0.82+ Hermes moves
# to com/facebook/hermes (sdks/hermes-engine/hermes-utils.rb), so add that
# path when upgrading.
artifacts=(
  reactnative-dependencies-debug reactnative-dependencies-release
  reactnative-core-debug reactnative-core-release
  hermes-ios-debug hermes-ios-release
)
dir="com/facebook/react/react-native-artifacts/$version"
mkdir -p "$mirror/$dir"

sha1_of() { shasum -a 1 "$1" | cut -d' ' -f1; }

for artifact in "${artifacts[@]}"; do
  rel="$dir/react-native-artifacts-$version-$artifact.tar.gz"
  file="$mirror/$rel"

  expected=
  for src in "${sources[@]}"; do
    if expected=$(curl -fsSL --connect-timeout 20 --max-time 60 --retry 3 --retry-all-errors "$src/$rel.sha1"); then
      expected=${expected%% *}
      [[ "$expected" =~ ^[0-9a-f]{40}$ ]] && break
    fi
    expected=
  done
  if [[ -z "$expected" ]]; then
    echo "::error::could not fetch the SHA-1 of $rel from any source" >&2
    exit 1
  fi

  if [[ -f "$file" && "$(sha1_of "$file")" == "$expected" ]]; then
    echo "[rn-ios-maven-mirror] $artifact: from the Actions cache (sha1 $expected)"
    continue
  fi
  rm -f "$file"

  part="$file.part"
  fetched_from=
  for round in 1 2 3 4; do
    for src in "${sources[@]}"; do
      # Resume what an earlier source or round left: the bytes are the same.
      status=0
      curl -fsSL -C - --connect-timeout 20 --speed-limit 100000 --speed-time 20 \
        -o "$part" "$src/$rel" || status=$?
      if [[ -f "$part" && "$(sha1_of "$part")" == "$expected" ]]; then
        fetched_from=$src
        break 2
      fi
      # A finished transfer (or a range past the end, 33) that does not
      # match is corrupt: resuming it can never fix it.
      if ((status == 0 || status == 33)); then rm -f "$part"; fi
      size=0
      if [[ -f "$part" ]]; then size=$(wc -c <"$part" | tr -d ' '); fi
      echo "::warning::$artifact: incomplete from $src in round $round ($size bytes so far); trying the next source"
    done
    sleep $((round * 5))
  done
  if [[ -z "$fetched_from" ]]; then
    # A wrong but complete file would never match: start afresh next time.
    rm -f "$part"
    echo "::error::could not download $rel with SHA-1 $expected" >&2
    exit 1
  fi
  mv "$part" "$file"
  echo "[rn-ios-maven-mirror] $artifact: downloaded from $fetched_from (sha1 $expected)"
done
