#!/usr/bin/env bash
# Finds the prebuilt artifacts for a release, for release-publish.yml.
#
#   SHA=<commit> VERSION=<version> [ARTIFACTS_RUN_ID=<id>] \
#     dev/release-publish/resolve-artifacts.sh
#
# Takes a successful release-artifacts.yml run on `release` or
# `changeset-release/*` that built <sha>'s tree,
# whose release-manifest names the commit it built, the tree and the version
# (dev/release-publish/producer-run.mjs). Two builds of one tree differ in their
# bytes, and a release must come from one: if several runs fit, it lists them and
# stops. ARTIFACTS_RUN_ID names one instead; it is held to the same rule.
#
# Writes to GITHUB_OUTPUT: run_id (where the release-* artifacts are),
# source_sha (the commit they were built from), tree, inspector_run_id.
set -euo pipefail
: "${SHA:?}" "${VERSION:?}" "${GH_REPO:?}"
out="${GITHUB_OUTPUT:-/dev/stdout}"
tree="$(gh api "repos/${GH_REPO}/git/commits/${SHA}" --jq .tree.sha)"
echo "tree=${tree}" >> "${out}"
echo "release ${VERSION} at ${SHA}, tree ${tree}"

# Supply-chain rule (dev/release-publish/producer-run.mjs): a successful
# release-artifacts.yml run of this repository on `release` or
# `changeset-release/*` (push or dispatch) that built a commit with this tree, and whose release-manifest
# names that commit, tree and version.
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# release-artifacts.yml as the published commit has it: a changeset-release/*
# producer counts only if it carries the trusted-cache guard (jazz#6168).
workflow_at_sha="$(mktemp)"
gh api "repos/${GH_REPO}/contents/.github/workflows/release-artifacts.yml?ref=${SHA}" --jq .content 2>/dev/null |
  base64 -d > "${workflow_at_sha}" 2>/dev/null || : > "${workflow_at_sha}"
# ...and only if the published tree has the contract test that proves the rest
# of the tree honours the guard.
trusted_cache_test=false
if gh api "repos/${GH_REPO}/contents/dev/gates/test/release-artifacts-trusted-caches.test.mjs?ref=${SHA}" --silent 2>/dev/null; then
  trusted_cache_test=true
fi
# <run id> -> prints the run's head_sha when it may be imported; 1 when it may
# not, 2 when GitHub didn't answer or it has no manifest to judge it by.
producer_ok() {
  local dir head head_tree
  dir="$(mktemp -d)"
  gh api "repos/${GH_REPO}/actions/runs/$1" > "${dir}/run.json" || return 2
  head="$(jq -r .head_sha "${dir}/run.json")"
  head_tree="$(gh api "repos/${GH_REPO}/git/commits/${head}" --jq .tree.sha)" || return 2
  gh run download "$1" -R "${GH_REPO}" -n release-manifest -D "${dir}" >/dev/null 2>&1 ||
    { echo "run $1: no release-manifest" >&2; return 2; }
  SHA="${SHA}" TREE="${tree}" VERSION="${VERSION}" GH_REPO="${GH_REPO}" HEAD_TREE="${head_tree}" \
    RELEASE_ARTIFACTS_WORKFLOW="${workflow_at_sha}" TRUSTED_CACHE_TEST_PRESENT="${trusted_cache_test}" \
    node "${here}/producer-run.mjs" "${dir}/run.json" "${dir}/manifest.json" >&2 || return 1
  echo "${head}"
}

candidates=()
if [ -n "${ARTIFACTS_RUN_ID:-}" ]; then
  candidates=("${ARTIFACTS_RUN_ID}")
else
  # Runs of ${SHA} itself, newest first; then the release branches' runs.
  for query in "head_sha=${SHA}&" "branch=release&" "branch=changeset-release%2Frelease&"; do
    runs="$(gh api "repos/${GH_REPO}/actions/workflows/release-artifacts.yml/runs?${query}status=success&per_page=50")" ||
      { echo "::error::couldn't list the release-artifacts runs (${query%&})"; exit 1; }
    mapfile -t -O "${#candidates[@]}" candidates < <(jq -r --arg tree "${tree}" \
      '.workflow_runs | sort_by(.created_at) | reverse | .[] | select((.head_commit.tree_id // $tree) == $tree) | .id' <<<"${runs}")
  done
fi
fits=()
seen=" "
for run in "${candidates[@]}"; do
  case "${seen}" in *" ${run} "*) continue ;; esac
  seen="${seen}${run} "
  if source_sha="$(producer_ok "${run}")"; then
    fits+=("${run} ${source_sha}")
  elif [ $? -eq 2 ]; then
    echo "::error::couldn't read release-artifacts run ${run}, which may be a second build of ${VERSION}. Start again, or name the build with artifacts-run-id."
    exit 1
  fi
done
if [ "${#fits[@]}" -gt 1 ]; then
  list=""
  for fit in "${fits[@]}"; do
    list+="%0A- $(gh api "repos/${GH_REPO}/actions/runs/${fit% *}" \
      --jq '"\(.id): commit \(.head_sha[:10]) on \(.head_branch), finished \(.updated_at), \(.html_url)"')"
  done
  echo "::error::${#fits[@]} builds fit ${VERSION}, and their files differ. Start again with artifacts-run-id set to one of them. If something of ${VERSION} is published already, name the build it came from.${list}"
  exit 1
fi
if [ "${#fits[@]}" -eq 1 ]; then
  read -r run source_sha <<<"${fits[0]}"
  echo "release-artifacts run ${run} built ${source_sha} (tree ${tree}): its artifacts, and its inspector-prebuilt"
  {
    echo "run_id=${run}"
    echo "source_sha=${source_sha}"
    echo "inspector_run_id=${run}"
  } >> "${out}"
  exit 0
fi
if [ -n "${ARTIFACTS_RUN_ID:-}" ]; then
  echo "::error::release-artifacts run ${ARTIFACTS_RUN_ID} may not be published for ${SHA} (see above)"
  exit 1
fi

echo "::error::No successful release-artifacts.yml run built tree ${tree} at ${VERSION}."
exit 1
