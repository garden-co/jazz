#!/usr/bin/env bash
# The Blood runtime, packages/jazz-blood (over crates/jazz-ffi's C ABI): an app
# given the release's library archive starts, `blood check` and `blood lint`
# pass, the programs it must refuse are refused, and its tests pass, plain and
# under AddressSanitizer, against a jazz-tools server and Jazz's test relay on
# 127.0.0.1. Then what users build on it: the example app's bindings are current
# and its tests sign in and pass, the generator's goldens compile, and an app
# outside the workspace builds with the runtime as a Git dependency. Linux only.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${root}"
package="${root}/packages/jazz-blood"
fixture="${package}/fixtures/app"
example="${package}/example"

work="$(mktemp -d "${TMPDIR:-/tmp}/blood-gate-XXXXXX")"
core="" relay="" compiles=""
# Stops only the two processes this script started.
stop_servers() {
  local pid
  for pid in ${relay} ${core}; do
    kill "${pid}" 2>/dev/null && wait "${pid}" 2>/dev/null || true
  done
  core="" relay=""
}
trap 'stop_servers; [ -z "${compiles}" ] || wait "${compiles}" || true; rm -rf "${work:?}"' EXIT

blood_version="0.0.26"
blood_sha256="48d8559540831112ae35d5699db990eec5176566eee8e3ac29505fd34e62c1e6"
if [ "$(blood --version 2>/dev/null | cut -d' ' -f2)" != "${blood_version}" ]; then
  # Only this user can write here, and a compiler is moved in once it is whole,
  # so one that is there was checked when it was downloaded.
  blood_tools="${RUNNER_TEMP:-${XDG_CACHE_HOME:-${HOME}/.cache}/jazz-gates}"
  blood_root="${blood_tools}/blood-${blood_version}"
  if [ ! -x "${blood_root}/blood" ]; then
    dev/ci/fetch-verified.sh "${blood_sha256}" "${work}/blood.tgz" \
      "https://github.com/anomalyco/blood/releases/download/v${blood_version}/blood-${blood_version}-linux-x86_64.tar.gz"
    (
      umask 077
      mkdir -p "${blood_tools}"
      unpacked="$(mktemp -d "${blood_tools}/blood-unpacking-XXXXXX")"
      trap 'rm -rf "${unpacked:?}"' EXIT
      tar -C "${unpacked}" -xzf "${work}/blood.tgz"
      # Another run may have put it there first.
      mv -T "${unpacked}" "${blood_root}" || [ -x "${blood_root}/blood" ]
    )
  fi
  export PATH="${blood_root}:${PATH}"
fi
blood --version
export BLOOD_OFFLINE=1 BLOOD_PKG_CACHE="${work}/pkg-cache"
# The CI container runs as another user than the one that owns the checkout.
[ -z "${GITHUB_ACTIONS:-}" ] || git config --global --add safe.directory "${root}"

cargo build -p jazz-ffi
cargo build -p jazz-tools --bin jazz-tools
cargo build -p jazz-app-support --features test-relay --bin jazz-app-test-relay
target="${CARGO_TARGET_DIR:-${root}/target}/debug"

# A workspace in a fresh folder: a copy of the runtime, without the library its
# own tests link, and an app of the one given program that depends on it.
app_workspace() { # folder, program
  mkdir -p "$1/app"
  cp -R "${package}" "$1/jazz"
  rm -rf "$1/jazz/lib" "$1/jazz/workspace.blood" "$1/jazz/.blood" "$1/jazz/refused" "$1/jazz/example"
  cp "$2" "$1/app/main.blood"
  printf 'Workspace { members: ["jazz", "app"], toolchain: "%s" }\n' "${blood_version}" >"$1/workspace.blood"
  cat >"$1/app/package.blood" <<'EOF'
Package {
    name: "app"
    entry: "app.main"
    ffi: Ffi { common: Link { lib_dirs: ["vendor/lib"] } }
    deps: [
        Dep {
            name: "jazz"
            source: .Path { path: "../jazz" }
            allow_ffi: true
        }
    ]
}
EOF
}

# The documented install: the archive as a release packs it, holding both
# libraries, and only the static one taken out. With the shared library beside
# it the linker picks that, and the app doesn't start.
mkdir "${work}/stage"
cp "${target}/libjazz_ffi.a" "${target}/libjazz_ffi.so" "${work}/stage/"
tar -C "${work}/stage" -I 'gzip -1' -cf "${work}/libjazz_ffi-linux-x86_64.tar.gz" .
cat >"${work}/smoke.blood" <<'EOF'
namespace app

pub fn main() -> u8 needs { std.sys.Stdio } {
    provide { jazz.Native } {
        try { let _ = jazz.generate_device_key()? } catch {
            jazz.Error { message, .. } => {
                std.sys.Stdio.eprintln("jazz: $message")
                return 1
            }
        }
    }
    0
}
EOF
app_workspace "${work}/install" "${work}/smoke.blood"
(
  cd "${work}/install/app"
  mkdir -p vendor/lib && tar -xzf "${work}/libjazz_ffi-linux-x86_64.tar.gz" -C vendor/lib ./libjazz_ffi.a
  cd ..
  blood build app.main -o "${work}/smoke"
)
"${work}/smoke"
echo "blood-bindings: an app installed from the archive starts"

(cd "${example}" && "${target}/jazz-tools" generate --check)

mkdir -p "${package}/lib" "${example}/vendor/lib"
cp --remove-destination "${target}/libjazz_ffi.a" "${package}/lib/"
cp --remove-destination "${target}/libjazz_ffi.a" "${example}/vendor/lib/"
(cd "${package}" && blood check && blood lint)

# What follows, up to the refused programs, is set up here and compiled beside
# them: none of it touches the folders they use.
# The generator's committed goldens, each as the bindings of an app of its own.
goldens=0
while read -r golden; do
  goldens=$((goldens + 1))
  dir="${work}/golden-${goldens}"
  app_workspace "${dir}" "${work}/smoke.blood"
  cp "${golden}" "${dir}/app/jazz_app.blood"
  printf '%s\n' "${golden}" >"${dir}/golden"
done < <(git ls-files 'crates/jazz-codegen/tests/**/jazz_app.blood')
[ "${goldens}" -ge 3 ] || { echo "blood-bindings: expected 3 goldens, found ${goldens}" >&2; exit 1; }

# The example as an app of its own, with the runtime fetched from a local
# one-commit repository: what a user's manifest says, which a path dependency
# doesn't check.
repo="${work}/repo" outside="${work}/outside"
mkdir -p "${repo}" "${outside}/vendor/lib"
git ls-files -z --cached --others --exclude-standard packages/jazz-blood |
  xargs -0 sh -c 'for f; do [ ! -e "$f" ] || cp --parents "$f" "$0" || exit 1; done' "${repo}"
git -C "${repo}" init -q
git -C "${repo}" add -A
git -C "${repo}" -c user.name=gate -c user.email=gate@localhost -c commit.gpgsign=false commit -qm runtime
cp "${example}/main.blood" "${example}/jazz_app.blood" "${outside}/"
cp "${target}/libjazz_ffi.a" "${outside}/vendor/lib/"
cat >"${outside}/package.blood" <<EOF
Package {
    name: "todo"
    entry: "todo.main"
    toolchain: "${blood_version}"
    ffi: Ffi { common: Link { lib_dirs: ["vendor/lib"] } }
    deps: [
        Dep {
            name: "jazz"
            source: .Git { url: "file://${repo}", rev: "$(git -C "${repo}" rev-parse HEAD)", path: "packages/jazz-blood" }
            allow_ffi: true
            allow_callbacks: ["jazz_blood_on_event", "jazz_blood_on_request"]
        }
    ]
}
EOF
# And one program that runs the generated code for every column type.
types="${work}/types"
app_workspace "${types}" "${package}/fixtures/types/main.blood"
cp crates/jazz-codegen/tests/blood-apps/types/jazz_app.blood "${types}/app/"
mkdir -p "${types}/app/vendor/lib"
cp "${target}/libjazz_ffi.a" "${types}/app/vendor/lib/"
compile_apps() {
  local n
  for n in $(seq "${goldens}"); do
    (cd "${work}/golden-${n}" && blood check) ||
      { echo "blood-bindings: $(<"${work}/golden-${n}/golden") doesn't compile" >&2; return 1; }
  done
  # Locking fetches the dependency, which BLOOD_OFFLINE refuses.
  (cd "${outside}" && env -u BLOOD_OFFLINE blood pkg lock && blood build todo.main -o "${work}/todo") || return 1
  "${work}/todo" key >/dev/null || return 1
  if "${work}/todo" unknown 2>"${work}/todo.err"; then echo "todo accepted an unknown command" >&2; return 1; fi
  grep -q '^todo:' "${work}/todo.err" || return 1
  echo "blood-bindings: an app with the runtime as a Git dependency builds and starts"
  (cd "${types}" && blood build app.main -o "${work}/types-run") || return 1
  "${work}/types-run" || return 1
  echo "blood-bindings: the generated code for every column type runs"
}
# A package cache of its own: the tests run while this fetches.
BLOOD_PKG_CACHE="${work}/pkg-cache-compiles" compile_apps >"${work}/compiles.log" 2>&1 &
compiles=$!

# Each program is named for the one diagnostic that must refuse it, and has a
# control in control/: the same program without the mistake, which must pass.
# Both are checked the same way, so the refusal is the mistake's alone.
refused=0
for program in "${package}"/refused/*.blood; do
  code="$(basename "${program}" .blood)"
  [ "${code}" != package ] || continue # that folder's manifest
  for kind in control refused; do
    dir="${work}/${kind}-${code}"
    source="${program}"
    [ "${kind}" = refused ] || source="${package}/refused/control/${code}.blood"
    app_workspace "${dir}" "${source}"
    status=0
    (cd "${dir}" && blood --json check) >"${dir}.json" || status=$?
    # "ok", or each distinct diagnostic code.
    got="$(node -e '
      const report = JSON.parse(require("node:fs").readFileSync(process.argv[1], "utf8"));
      const codes = report.diagnostics.map((text) => /rejected (\w+):/.exec(text)?.[1] ?? text);
      console.log(report.ok ? "ok" : [...new Set(codes)].join(" "));
    ' "${dir}.json")"
    want=ok
    [ "${kind}" = control ] || want="${code}"
    if [ "${got}" != "${want}" ] || { [ "${kind}" = control ] && [ "${status}" != 0 ]; }; then
      cat "${dir}.json"
      echo "blood-bindings: ${source}: expected ${want}, got ${got}" >&2
      exit 1
    fi
  done
  refused=$((refused + 1))
done
[ "${refused}" -ge 4 ] || { echo "blood-bindings: expected at least 4 refused programs, found ${refused}" >&2; exit 1; }

status=0
wait "${compiles}" || status=$?
compiles=""
cat "${work}/compiles.log"
[ "${status}" = 0 ] || exit 1

# The server always listens on every interface; this keeps it to this machine.
cc -shared -fPIC -o "${work}/loopback.so" -xc - -ldl <<'EOF'
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <dlfcn.h>
int bind(int fd, const struct sockaddr *addr, socklen_t len) {
  int (*real)(int, const struct sockaddr *, socklen_t) = dlsym(RTLD_NEXT, "bind");
  struct sockaddr_in in;
  if (addr->sa_family != AF_INET || len < sizeof in) return real(fd, addr, len);
  in = *(const struct sockaddr_in *)addr;
  in.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  return real(fd, (struct sockaddr *)&in, sizeof in);
}
EOF

wait_line() { # file, pid, what: until the file holds a whole line
  local _
  for _ in $(seq 600); do
    [ "$(wc -l 2>/dev/null <"$1" || echo 0)" -gt 0 ] && return
    kill -0 "$2" 2>/dev/null || break
    sleep 0.1
  done
  echo "blood-bindings: $3 didn't start" >&2
  cat "${work}"/*.log >&2
  exit 1
}

# A server and a relay in memory, with a random app id and random secrets.
start_servers() { # the folder of the app's jazz.app.json
  local secrets
  JAZZ_APP_ID="$(cat /proc/sys/kernel/random/uuid)"
  secrets=(
    "JAZZ_BACKEND_SECRET=$(cat /proc/sys/kernel/random/uuid)"
    "JAZZ_ADMIN_SECRET=$(cat /proc/sys/kernel/random/uuid)"
  )
  rm -f "${work}/port" "${work}/url"
  env "${secrets[@]}" RUST_LOG=warn LD_PRELOAD="${work}/loopback.so" JAZZ_BOUND_PORT_FILE="${work}/port" \
    "${target}/jazz-tools" server "${JAZZ_APP_ID}" --in-memory --port 0 >"${work}/core.log" 2>&1 &
  core=$!
  wait_line "${work}/port" "${core}" "the server"
  env "${secrets[@]}" RUST_LOG=warn "${target}/jazz-app-test-relay" \
    --core "http://127.0.0.1:$(<"${work}/port")" --app-id "${JAZZ_APP_ID}" \
    --app "$1/jazz.app.json" --permissions "$1/jazz.permissions.json" \
    >"${work}/url" 2>"${work}/relay.log" &
  relay=$!
  wait_line "${work}/url" "${relay}" "the relay"
  JAZZ_URL="$(<"${work}/url")"
  export JAZZ_APP_ID JAZZ_URL
}

# Tests tagged "offline" run after the servers stop, on what the others left in
# JAZZ_DATA_DIR.
run_tests() { # blood test flags
  JAZZ_DATA_DIR="$(mktemp -d "${work}/data-XXXXXX")"
  export JAZZ_DATA_DIR
  start_servers "${fixture}"
  (cd "${package}" && blood test jazz "$@" --skip-tag offline)
  stop_servers
  (cd "${package}" && blood test jazz "$@" --tag offline)
}
run_tests
run_tests --asan

JAZZ_DATA_DIR="$(mktemp -d "${work}/data-XXXXXX")"
export JAZZ_DATA_DIR
start_servers "${example}"
(cd "${package}" && blood test todo)
stop_servers
