# Making an optional column required: compatibility

One lens operation, `RequireColumn` (SPEC 10.11). It adds bytes in four
places. An app that doesn't use it writes the bytes it wrote before, on disk
and on the wire, except the feature bit in its `Hello`.

| What                                                  | Name                        | Who sees it                        | Pinned by                                            |
| ----------------------------------------------------- | --------------------------- | ---------------------------------- | ---------------------------------------------------- |
| Lens operation, tag 7 of `jazz-migration-lens-v1`     | the lens codec              | whoever is given the lens          | `the_require_column_lens_op_is_pinned`               |
| Catalogue cells with `source` `$null-default`         | `catalogue-null-default-v1` | links with `FEATURE_NULL_DEFAULTS` | `null_default_catalogue_cells_are_pinned`            |
| Catalogue version with a `__jazz_stand_in_…` table    | `catalogue-stand-in-v1`     | links without it, and their stores | `a_stand_in_is_pinned`                               |
| `_jazz_null_defaults`, created with the first default | part of storage format 1    | the store                          | `a_default_is_recorded_without_a_new_storage_format` |

`FEATURE_NULL_DEFAULTS` is bit 24 of the negotiated features. No earlier build
set it.

Only the new version reads nulls by a default, and only a Jazz with the
operation can build an app of that version.

- **Older client, newer server.** It runs the optional version and reads the
  nulls, as it did. The server doesn't tell it of the new version, which it
  would read wrongly, but of a stand-in with the version's columns, the
  required ones optional. The client keeps the values of columns added with or
  after the operation, and has them once it is updated, offline too. Without a
  stand-in it skipped them: after the update they read as null or their
  default, and saving a whole row wrote that over the server's value.
  Tried with the released beta.11: updating at once, going back to beta.11 and
  updating again, with columns added before, with and after, and updating with
  the required column a reference that also routes.
- **The client's update needs this too.** The new version stores its columns
  where the stand-in does, and a Jazz that takes the stand-in for another
  lineage refuses to open the store. Every release with `RequireColumn` must
  have both halves.
- **After every client is updated,** each store keeps a catalogue entry and an
  empty table per stand-in. Nothing reads them, and a client that goes back to
  an earlier Jazz still finds them.
- **Older relay.** It keeps the values for its clients like any older client.
  It refuses the writes of an updated client, whose version it can't be told
  of (`SchemaVersionNotDeployed`): the client rolls them back and the app is
  told. No released client gets there. A browser tab doesn't join a worker
  that holds the store under another schema, and in React Native the relay
  and its clients are one native build. A Rust host with a relay of its own
  updates the relay first.
- **React Native, new JavaScript on an older native build.** The app can't
  open its database: beta.11's relay refuses a bundle with the operation
  before it touches the store. Run with its native code on Linux: the store
  file is unchanged, and the updated build opens it with its rows and unsent
  changes and sends them.
- **Newer client, older server.** The older server refuses the app's deploy
  (an operation it doesn't know), so no such pair serves the new version.
- **Server rolled back to an earlier Jazz: not supported.** Once a migration
  with the operation is deployed, an earlier server doesn't start on the store:
  it can't read the lens in `_jazz_lenses` (tried with beta.11: ``unknown
  variant `RequireColumn` ``). Clients of every version stop syncing and keep
  their writes. Updating the server again brings them back: a beta.11 client's
  write made meanwhile then arrived. The engine alone, which doesn't read
  lenses, opens the store under the optional version and loses nothing, but
  tells clients of the new version without its default, and those on the
  optional version refuse the link.
  Keeping only the lens out of the earlier server's sight doesn't help: it then
  refuses to deploy the app, as nothing connects its two versions. It would
  have to miss the version's schema and permissions too, and those of every
  later version, which would cut off the clients on them.
- **Clients without a store.** Their queries run on the server under their
  version, so they read the default whatever their Jazz.

Rolling back the app alone, on the same Jazz, works.
