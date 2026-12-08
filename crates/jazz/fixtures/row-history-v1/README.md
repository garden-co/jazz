# `row-history-v1` store

An authority written by `produce_row_history_corpus_v1` in
`crates/jazz/tests/history_truncation.rs` (ignored;
`JAZZ_WRITE_ROW_HISTORY_CORPUS=1`), gzip-compressed and base64-encoded:
`notes` row 1 updated twice and then truncated (`Db::truncate_history`), so
`_jazz_row_history` holds its floor and operation id; row 2 keeps its full
history.

- `server.sqlite.gz.base64`: SHA-256 of the SQLite file
  `0f43edc9534d7587f6af30fcb1652ff3717146baf06a563388763a5abbf50423`.

`the_pinned_row_history_store_reopens` reads it back. The file is never
regenerated: a change to the encoding names a new version and adds a new
fixture beside this one.
