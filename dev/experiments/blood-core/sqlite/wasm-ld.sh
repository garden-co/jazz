#!/bin/sh
# The linker for Blood's Wasm build (BLOOD_WASM_LD): adds SQLite. Blood only links again when this
# file changes, so remove its output after rebuilding SQLite.
exec "${WASM_LD:-wasm-ld}" "$@" "$(dirname -- "$0")/../blood/lib/libsqlite3wasm.a"
