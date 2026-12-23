# Changing a column's optionality: compatibility

Two lens operations, `RequireColumn` and `RelaxColumn` (SPEC 10.11). They add
bytes in four places. An app that uses neither writes the bytes it wrote
before, on disk and on the wire, except the feature bit in its `Hello`.

| What                                                                   | Name                        | Who sees it                        | Pinned by                                 |
| ---------------------------------------------------------------------- | --------------------------- | ---------------------------------- | ----------------------------------------- |
| Lens operations, tags 7 and 8 of `jazz-migration-lens-v1`              | the lens codec              | whoever is given the lens          | `optionality_lens_ops_are_pinned`         |
| Catalogue cells with `source` `$null-default` or `$null-default-older` | `catalogue-null-default-v1` | links with `FEATURE_NULL_DEFAULTS` | `null_default_catalogue_cells_are_pinned` |
| `_jazz_null_defaults`, created with the first default                  | part of the store           | the store                          | the format-2 corpus                       |
| `_jazz_format` = 2, set by the first `RelaxColumn`                     | storage format 2            | whoever opens the store            | the format-2 corpus                       |

`FEATURE_NULL_DEFAULTS` is bit 24 of the negotiated features. No earlier build
set it.

## Optional to required

Only the new version reads nulls by a default, and only a Jazz with the
operation can build an app of that version.

- **Older client, newer server.** It runs the optional version and reads the
  nulls, as it did. The server doesn't tell it of the new version, which it
  would read wrongly.
- **Newer client, older server.** The older server refuses the app's deploy
  (an operation it doesn't know), so no such pair serves the new version.
- **Server rolled back to an earlier Jazz.** It opens the store (format 1)
  under the optional version, reads and writes it, and a later upgrade reads
  what it wrote. It refuses the new version.

## Required to optional

The older version now meets nulls in a column it requires. A Jazz from before
the operation would hand them to the app, so it must not serve or read them.

- **Older client, newer server.** Refused with `unsupported_feature`,
  `jazz_update_required`, never retried. A client's link takes this as final
  and reports the message. Its local rows and pending writes stay, and sync once it
  updates. Links without the feature that are open when the store changes are
  ended the same way.
- **Server rolled back to an earlier Jazz.** It refuses to open the store
  (format 2) and leaves it as it was. Its message says to delete the store and
  resync, which is right for a replica and wrong for a server: the changeset
  and the docs say so. There is no way back but upgrading again.
- **A client's own store** moves to format 2 when it learns of the default. A
  client rolled back to an older Jazz refuses its store as it does any newer
  format.

Rolling back the app alone, on the same Jazz, works in both directions.

## Clients without a store

A thin client's queries run on the server under its version, so it reads the
default whatever its Jazz. It is not refused.

## Not covered

A client's older Jazz can't be told in advance which of its versions the
migration affects, so every link without the feature is refused, whatever
tables it uses.
