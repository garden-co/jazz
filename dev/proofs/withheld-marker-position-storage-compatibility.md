# Positions on withheld markers

Compatibility write-up for the `at` column of `_jazz_withheld`, added by
time-travel reads ([jazz#6730](https://github.com/garden-co/jazz/pull/6730)),
as the AGENTS.md "Durable encodings" rule requires. SPEC 8 §8.4 has the
normative rule for `CurrentHidden`; the wire side is negotiated separately by
`FEATURE_HIDDEN_CURRENT` (bit 22).

## Old form

`_jazz_withheld (tbl TEXT NOT NULL, id BLOB NOT NULL, _branch BLOB NOT NULL,
PRIMARY KEY (tbl, id, _branch)) WITHOUT ROWID`, created by a replica's first
marker, never on open. A marker names a row whose current version the replica
may not read. In a branch view over a base it masks the base's row of the id.
Authorities never write it.

## New form

Encoding `withheld_at.v1`: the same table with one more nullable column,
`at INTEGER`. A table created by this build has it from the start
(`sync::WITHHELD_DDL`).

- `at` is the authority seq of the current version the replica was told it
  may not read (`CurrentHidden`). A version received from before `at` is
  history and keeps the marker. Any other version lifts it.
- `at IS NULL` is a marker without a position, the only kind the old form has.
  A marker without a position replaces the one held. A positioned marker
  keeps the later of the two positions.
- Current reads of a table with markers leave out the rows they name.
  History and past reads list no version at or after a marker's `at`.

Storage format stays 1 (`format::STORAGE_FORMAT`).

## Upgrade path

A store written before this change keeps its table as it was until it needs
a position:

- **Open:** it neither alters nor adds anything (`sync::open_withheld` only
  reads `pragma_table_info`), so a store this build only opens, reads and
  ticks keeps its file. The browser corpus's "reading changes nothing durable"
  checks that.
- **Until a positioned marker:** its markers have no position, exactly as
  before. Reads leave out the rows they name, and history reads list every
  version (compiled without the `at` condition while the column is missing).
- **First positioned marker:** its write adds the column
  (`ALTER TABLE _jazz_withheld ADD COLUMN at INTEGER`) in that write's own
  transaction, then records `at`. Existing markers keep `at IS NULL`.

The store remembers in memory whether the column exists, as it remembers
which tables have markers. Markers are written only while a sync tick applies
what it received, inside the tick's scope. When that scope rolls back, the
store reads both facts from the file again (`Store::reload_withheld`), so it
never names a table or column the rollback removed. The next `CurrentHidden`
adds the column again.

Receipts:

- `storage_corpus::reading_the_pinned_client_store_leaves_its_withheld_markers_unpositioned`:
  the pinned format-1 client, whose table has no `at` and one marker, is
  opened, read through its draft view and ticked. Its table's SQL, marker
  count and columns are unchanged, and the marker still hides its row.
- `history_permissions::a_store_from_before_marker_positions_keeps_its_markers`:
  a store whose table lost `at` reopens without gaining it and still skips the
  marked row. The next `CurrentHidden` adds the column and records a position.
- `history_permissions::a_rolled_back_tick_takes_the_position_column_with_it`:
  a tick that adds the column and then fails takes the column with it. History
  reads of the marked table still work, and the next `CurrentHidden` adds the
  column again.

The pinned format-1 corpora are not re-pinned. They are frozen since alpha.60,
and they are the old form this path upgrades from.

## Downgrade and mixed builds

An older build (beta.10 and earlier) opens a store written by this one: the
format stamp is unchanged. It writes and lifts markers by `(tbl, id,
_branch)`, which still works with the extra column, and leaves `at` alone.

What it lacks is the skip on current reads outside a branch view. Take a row
whose older version this replica may read and whose current version it may
not: a past or history read here keeps that older version as the row's
current version under a positioned marker. An older build reading the same
store (after a rollback, or an older tab sharing a browser store during a
deploy) shows that older version as current. It is **stale, not a leak**: the
reader was allowed that version. It stays until the row's marker is lifted by
a version the replica may read, or the store is reset.

A format bump would avoid this, but every older build would then refuse every
store, and users would delete and resync, for a case that needs a time-travel
read of a row the reader has since lost. Approvers should weigh that
trade-off.

## Wire

Separate from storage. A peer sends `CurrentHidden` (tag 25) and pinned reads
(`ReadSpan` tag 2) only to one offering `FEATURE_HIDDEN_CURRENT`, bit 22 of
`Hello`'s features (bit 21 is claimed by
[jazz#6102](https://github.com/garden-co/jazz/pull/6102)). It's pinned in
`sync_wire_corpus::hidden_current_feature_bit` and
`sync_wire_corpus::pinned_read_v1_bytes`.
