#!/usr/bin/env bash

# Install the small, explicitly allowlisted set of Cargo tools used by package
# builds. Keeping this in-repository avoids making every Linux build depend on
# downloading another action before its first build step can start.
set -euo pipefail

case "${JAZZ_RUST_TOOL:?JAZZ_RUST_TOOL must name a pinned tool}" in
  sccache@0.15.0)
    crate=sccache
    version=0.15.0
    binary=sccache
    # The same pinned release and SHA-256 the CI toolchain image installs
    # (dev/ci/toolchain/Dockerfile): building it from source took ~2 minutes
    # whenever the tool cache missed, which is every merge-group branch.
    # Per Linux architecture: x86_64 as the image, aarch64 for the arm runners.
    case "$(uname -m)" in
      x86_64)
        release_url=https://github.com/mozilla/sccache/releases/download/v0.15.0/sccache-v0.15.0-x86_64-unknown-linux-musl.tar.gz
        release_sha256=782d2b5dd7ae0a55ebe368ab258114d0928d019ac2d949ab85d5d02f3926709e
        ;;
      aarch64)
        release_url=https://github.com/mozilla/sccache/releases/download/v0.15.0/sccache-v0.15.0-aarch64-unknown-linux-musl.tar.gz
        release_sha256=3a6a3712b49da3d263bf2d30d702de4302793016019e800bfb81c0c69401d8f8
        ;;
    esac
    ;;
  cargo-nextest@0.9.143)
    crate=cargo-nextest
    version=0.9.143
    binary=cargo-nextest
    ;;
  cargo-zigbuild@0.24.1)
    crate=cargo-zigbuild
    version=0.24.1
    binary=cargo-zigbuild
    ;;
  wasm-pack@0.13.1)
    crate=wasm-pack
    version=0.13.1
    binary=wasm-pack
    ;;
  *)
    echo "unsupported pinned Rust tool: ${JAZZ_RUST_TOOL}" >&2
    exit 64
    ;;
esac

install_root="${RUNNER_TEMP:?RUNNER_TEMP must be set}/jazz-rust-tool"

verify_installed_tool() {
  [[ -x "${install_root}/bin/${binary}" ]] &&
    "${install_root}/bin/${binary}" --version | grep -F "${binary} ${version}" >/dev/null
}

if [[ "${JAZZ_RUST_TOOL_CACHE_HIT:-}" == "true" ]]; then
  if verify_installed_tool; then
    echo "using validated cached ${JAZZ_RUST_TOOL}"
    echo "${install_root}/bin" >> "${GITHUB_PATH:?GITHUB_PATH must be set}"
    exit 0
  fi
  echo "::error::cached ${JAZZ_RUST_TOOL} failed version validation for ${JAZZ_RUST_TOOL_CACHE_KEY:-unknown cache key}; expected ${binary} ${version}. Bump installer-revision before retrying." >&2
  exit 65
fi

mkdir -p "${install_root}"
if [[ -n "${release_url:-}" && "$(uname -s)" == Linux ]]; then
  release_dir="$(mktemp -d)"
  # A download read, not a test: retry any failure, bounded and logged. curl's own --retry skips
  # non-standard statuses such as the 618 GitHub's release CDN answered on 2026-12-01.
  for attempt in 1 2 3 4; do
    curl -sSfL -o "${release_dir}/release.tar.gz" "${release_url}" && break
    [[ ${attempt} -lt 4 ]] || { echo "::error::download of ${release_url} failed 4 times" >&2; exit 1; }
    echo "::warning::download read retry ${attempt}/3 for ${release_url} (a download retry, not a test retry)" >&2
    sleep $((attempt * 5))
  done
  echo "${release_sha256}  ${release_dir}/release.tar.gz" | sha256sum --check --strict
  tar -xzf "${release_dir}/release.tar.gz" -C "${release_dir}"
  found="$(find "${release_dir}" -type f -name "${binary}" -perm -u+x | head -n 1)"
  test -n "${found}"
  install -D -m 0755 "${found}" "${install_root}/bin/${binary}"
  verify_installed_tool
  echo "${install_root}/bin" >> "${GITHUB_PATH:?GITHUB_PATH must be set}"
  exit 0
fi
cargo install "${crate}" --version "${version}" --locked --root "${install_root}"
verify_installed_tool
echo "${install_root}/bin" >> "${GITHUB_PATH:?GITHUB_PATH must be set}"
