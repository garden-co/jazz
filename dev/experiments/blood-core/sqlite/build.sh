#!/bin/sh
# Builds Jazz's vendored SQLite as two static libraries both languages link: libsqlite3native.a
# with rusqlite's flags, and libsqlite3wasm.a with Jazz's browser flags.
#   sqlite/build.sh            (needs clang and llvm-ar)
set -eu
here=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
src=$(CDPATH='' cd -- "${JAZZ:-$here/../../../..}/vendor/sqlite-wasm-rs" && pwd)
out="$here/../blood/lib"
mkdir -p "$out"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
CC=${CC:-clang}
AR=${AR:-llvm-ar}
cd "$src"

# The flags of rusqlite's "bundled" feature.
"$CC" -O3 -w -DSQLITE_CORE -DSQLITE_DEFAULT_FOREIGN_KEYS=1 -DSQLITE_ENABLE_API_ARMOR \
  -DSQLITE_ENABLE_COLUMN_METADATA -DSQLITE_ENABLE_DBSTAT_VTAB -DSQLITE_ENABLE_FTS3 \
  -DSQLITE_ENABLE_FTS3_PARENTHESIS -DSQLITE_ENABLE_FTS5 -DSQLITE_ENABLE_JSON1 \
  -DSQLITE_ENABLE_LOAD_EXTENSION=1 -DSQLITE_ENABLE_MEMORY_MANAGEMENT -DSQLITE_ENABLE_RTREE \
  -DSQLITE_ENABLE_STAT4 -DSQLITE_SOUNDEX -DSQLITE_THREADSAFE=1 -DSQLITE_USE_URI \
  -DHAVE_USLEEP=1 -DHAVE_ISNAN -DHAVE_LOCALTIME_R -fPIC \
  -c sqlite3/sqlite3.c -o "$tmp/native.o" &
native=$!

# Without SQLite's maths functions and 128-bit floats, whose helpers Blood's Wasm target doesn't
# ship. Nothing measured here uses them.
defs=$(sed -n '/^const FULL_FEATURED/,/^];/p' build.rs | grep -o '"-D[^"]*"' | tr -d '"' | grep -v MATH_FUNCTIONS)
musl=$(sed -n '/const C_SOURCE/,/^    ];/p' build.rs | grep -o '"[^"]*\.c"' | tr -d '"' \
  | grep -v -e math/ -e strtod -e floatscan -e shgetc -e stdio/ | sed 's|^|shim/musl/|')
mkdir "$tmp/wasm"
jobs=""
n=0
for f in sqlite3/sqlite3.c "$here/wasm_host.c" $musl; do
  n=$((n + 1))
  # shellcheck disable=SC2086
  "$CC" --target=wasm32-unknown-unknown -O3 -msimd128 -ffunction-sections -fdata-sections -w \
    -DLONGDOUBLE_TYPE=double -DPRINTF_ALIAS_STANDARD_FUNCTION_NAMES_HARD $defs \
    -Ishim -Ishim/musl/arch/generic -Ishim/musl/include -Isqlite3 -include shim/wasm-shim.h \
    -c "$f" -o "$tmp/wasm/$n.o" &
  jobs="$jobs $!"
done
for job in $native $jobs; do wait "$job"; done

rm -f "$out/libsqlite3native.a" "$out/libsqlite3wasm.a"
"$AR" rcs "$out/libsqlite3native.a" "$tmp/native.o"
"$AR" rcs "$out/libsqlite3wasm.a" "$tmp"/wasm/*.o
ls -l "$out"
