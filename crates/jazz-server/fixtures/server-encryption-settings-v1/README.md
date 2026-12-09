# Encryption settings, encoding `encryption-settings-v1`

A server's `jazz.sqlite` (storage format 1, `jazz::format::STORAGE_FORMAT`),
gzip-compressed and base64-encoded, holding the app's
`encryption.classicalKeys` setting and its two cuts as rows of
`_jazz_host_device_account_settings` (see `dev/proofs/server-host-tables.md`).

The file is never regenerated once it ships: a change it would not read
bumps the encoding and adds a new corpus beside this one.

- `jazz.sqlite.gz.base64`: SHA-256 of the SQLite file
  `76cefa56ac0b69b81ebefc771f06156be92f0def8ecf405017002d6e87947aa7`.

Producer: `produce_server_encryption_settings_v1` in
`crates/jazz-server/src/server/encryption_settings_corpus.rs` (ignored;
`JAZZ_WRITE_SERVER_ENCRYPTION_SETTINGS=1`). A server with a data dir and a
one-table schema (`notes`; app
`AppId::from_name("server-encryption-settings-corpus")`):

- accepted two notes, the second at position `62434051863552`;
- was sent `encryption-settings` `{"classicalKeys":"unpublished-only"}`,
  which recorded that position as the unpublished-only cut;
- accepted a third note, at position `62434051866624`;
- was sent `encryption-settings` `{"classicalKeys":"refuse"}`, which kept the
  unpublished-only cut and recorded that position as the refusal cut;
- shut down, which checkpoints the WAL into the file.

Its rows:

| name                          | value            |
| ----------------------------- | ---------------- |
| `encryption.classical-keys`   | `refuse`         |
| `encryption.unpublished-from` | `62434051863552` |
| `encryption.refuse-from`      | `62434051866624` |

The device-account stage's own row (`classical-keys`, `refuse`), which the
core decides when it opens, sits beside them; it belongs to the device-account
tables (`server-device-account-tables-v1`), not to this encoding.

Reader: `pinned_encryption_settings_read_back_and_accept_current_writes`,
run by exact name in `dev/gates/storage-compat.sh`.
