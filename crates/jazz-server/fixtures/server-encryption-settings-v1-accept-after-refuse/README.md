# Encryption settings after loosening, encoding `encryption-settings-v1`

A server's `jazz.sqlite` (storage format 1, `jazz::format::STORAGE_FORMAT`),
gzip-compressed and base64-encoded, holding the app's
`encryption.classicalKeys` setting back at `accept` after `refuse`, with
both cuts kept, as rows of `_jazz_host_device_account_settings` (see
`dev/proofs/server-host-tables.md`). Kept cuts under `accept` mean a
stricter stage was stored, so the core keeps refusing sync from clients that
cannot read the stage (E2EE §2.13 "Older clients").

The file is never regenerated once it ships: a change it would not read
bumps the encoding and adds a new corpus beside this one.

- `jazz.sqlite.gz.base64`: SHA-256 of the SQLite file
  `e2a68c36db1e8565e120e5f939f258371bd33ebc8ef85634da1d7f3a449946d5`.

Producer: `produce_server_encryption_settings_v1_accept_after_refuse` in
`crates/jazz-server/src/server/encryption_settings_corpus.rs` (ignored;
`JAZZ_WRITE_SERVER_ENCRYPTION_SETTINGS=1`). The same server and steps as
`server-encryption-settings-v1`:

- accepted two notes, the second at position `62434051897344`;
- was sent `encryption-settings` `{"classicalKeys":"unpublished-only"}`,
  which recorded that position as the unpublished-only cut;
- accepted a third note, at position `62434051899392`;
- was sent `encryption-settings` `{"classicalKeys":"refuse"}`, which kept the
  unpublished-only cut and recorded that position as the refusal cut;
- was sent `encryption-settings`
  `{"classicalKeys":"accept","allowLowering":true}`, which kept both cuts;
- shut down, which checkpoints the WAL into the file.

Its rows:

| name                          | value            |
| ----------------------------- | ---------------- |
| `encryption.classical-keys`   | `accept`         |
| `encryption.unpublished-from` | `62434051897344` |
| `encryption.refuse-from`      | `62434051899392` |

The device-account stage's own row (`classical-keys`, `refuse`), which the
core decides when it opens, sits beside them; it belongs to the device-account
tables (`server-device-account-tables-v1`), not to this encoding.

Reader: `pinned_loosened_encryption_settings_keep_refusing_older_clients`,
run by exact name in `dev/gates/storage-compat.sh`.
