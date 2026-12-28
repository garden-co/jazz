# Making an optional column required: compatibility

One lens operation, `RequireColumn` (SPEC 10.11). It adds bytes in three
places. An app that doesn't use it writes the bytes it wrote before, on disk
and on the wire, except the feature bit in its `Hello`.

| What                                                  | Name                        | Who sees it                        | Pinned by                                            |
| ----------------------------------------------------- | --------------------------- | ---------------------------------- | ---------------------------------------------------- |
| Lens operation, tag 7 of `jazz-migration-lens-v1`     | the lens codec              | whoever is given the lens          | `the_require_column_lens_op_is_pinned`               |
| Catalogue cells with `source` `$null-default`         | `catalogue-null-default-v1` | links with `FEATURE_NULL_DEFAULTS` | `null_default_catalogue_cells_are_pinned`            |
| `_jazz_null_defaults`, created with the first default | part of storage format 1    | the store                          | `a_default_is_recorded_without_a_new_storage_format` |

`FEATURE_NULL_DEFAULTS` is bit 24 of the negotiated features. No earlier build
set it.

Only the new version reads nulls by a default, and only a Jazz with the
operation can build an app of that version.

- **Older client, newer server.** The first deployed null default ends links
  without bit 24 and prevents new ones, even after going back to the optional
  schema. Hiding the version while sending rows could lose later columns.
  The existing `UnsupportedFeature` error with retry `Never` stops beta.11
  (`offline`, `stopped`). Updated SDKs recognize the `update_required:` message
  prefix. No replica reset is required. A compatible runtime on the optional
  schema still reads nulls and can sync pending writes from that same file.
- **Newer client, older server.** The older server refuses the app's deploy
  (an operation it doesn't know), so no such pair serves the new version.
- **Server rolled back to an earlier Jazz: not supported.** Once a migration
  with the operation is deployed, an earlier server doesn't start on the store:
  it can't read the lens in `_jazz_lenses` (tried with beta.11: ``unknown
  variant `RequireColumn` ``). Clients of every version stop syncing and keep
  their writes. Updating the server restores sync for compatible clients. The engine alone, which doesn't read
  lenses, opens the store under the optional version and loses nothing, but
  tells clients of the new version without its default, and those on the
  optional version refuse the link.
  Keeping only the lens out of the earlier server's sight doesn't help: it then
  refuses to deploy the app, as nothing connects its two versions. It would
  have to miss the version's schema and permissions too, and those of every
  later version, which would cut off the clients on them.
- **Clients without a store.** Thin clients also negotiate bit 24. The server
  applies the default when executing queries under the required schema.

Rolling back the app alone, on the same Jazz, works.
