# `row-history-v1` store

An authority beta.8 wrote (with `produce_row_history_corpus_v1`, then in
`crates/jazz/tests/history_truncation.rs`), gzip-compressed and
base64-encoded:
`notes` row 1 updated twice and then truncated (`Db::truncate_history`), so
`_jazz_row_history` holds its floor and operation id; row 2 keeps its full
history.

- `server.sqlite.gz.base64`: SHA-256 of the SQLite file
  `0f43edc9534d7587f6af30fcb1652ff3717146baf06a563388763a5abbf50423`.

It is a store as beta.8 wrote it. Truncations no longer keep a record of
their own (they write a version of the row instead, SPEC 4 §4.10), and
`a_beta_8_store_with_a_row_history_table_reopens_without_it` checks that
such a store reopens, migrates the markers, drops the table and reads as
before. The file is never regenerated.
