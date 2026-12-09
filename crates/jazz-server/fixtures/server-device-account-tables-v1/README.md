# Device-account host tables, storage format 1

A server's `jazz.sqlite` (storage format 1, `jazz::format::STORAGE_FORMAT`),
gzip-compressed and base64-encoded, holding the two device-account host tables
(see `dev/proofs/server-host-tables.md`): `_jazz_host_device_account_keys` with
one published composite key, and `_jazz_host_device_account_settings` with the
`classicalKeys` setting.

The file is never regenerated once it ships: a change it would not read
bumps the host-table layout and adds a new corpus beside this one.

- `jazz.sqlite.gz.base64`: SHA-256 of the SQLite file
  `5e02a802fbbf5bc9752cd0e05c30486a13e867461befb6c99359687ec6d3df6c`.

Producer: `produce_server_device_account_tables_v1` in
`crates/jazz-server/src/server/device_account_corpus.rs` (ignored;
`JAZZ_WRITE_SERVER_DEVICE_ACCOUNT_TABLES=1`). A server with a data dir and no
schema (app `AppId::from_name("server-local-first-tables-corpus")`) was:

- sent `publish-device-account-key` for the device account of seed `[7; 32]`
  (subject `e88416f6-67c8-5e26-8d53-25074d802540`), which stored its
  1,984-byte key under mechanism `jazz.sign.mldsa65-ed25519`, version 1 (a
  publish founds no account);
- sent `found-local-first` for that identity with `proofMechanism`
  `jazz.sign.mldsa65-ed25519/1` (its composite sign-in), which founded account
  `de3e1605-33ce-550c-a736-7b0ca21b328b`;
- sent `device-account-settings` `{"classicalKeys":"unpublished-only"}`, stored
  as the row `classical-keys` = `unpublished-only`;
- shut down, which checkpoints the WAL into the file.

Reader: `pinned_device_account_tables_read_back_and_accept_current_writes`, run
by exact name in `dev/gates/storage-compat.sh`.
