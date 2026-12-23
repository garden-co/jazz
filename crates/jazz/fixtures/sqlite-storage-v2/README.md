# SQLite storage format 2 corpus

A store whose migration made a required column optional (SPEC 10.11). Format 2
has format 1's layout; its stamp keeps a Jazz that would hand out the column's
nulls to a version requiring it from opening the file. A store without such a
migration stays in format 1 (`../sqlite-storage-v1/`).

- `server.sqlite.gz.base64`: an authority. SHA-256 of the SQLite file
  `d2d6b3367e344424f9bea812616e8a331d2680dffc497767ed6d1de43e2dadc2`.

Producer: `produce_sqlite_storage_corpus_v2` in
`crates/jazz/tests/column_optionality.rs` (ignored;
`JAZZ_WRITE_SQLITE_STORAGE_CORPUS=2`). It wrote `t(title, n)` with `n`
required and one row, then admitted a version that renames `n` to `rank` and
makes it optional, with backwards default 3, and wrote a row whose `rank` is
null. `_jazz_null_defaults` holds the one default, for the first version.

Once a release writes format 2 the file is immutable: a change it would not
read under is a new format with a corpus beside this one.
