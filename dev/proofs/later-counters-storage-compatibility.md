# Records for counters added after the first schema

Compatibility write-up for `counter_totals.v1` and `pending_versions.v1`,
added with [jazz#6830](https://github.com/garden-co/jazz/pull/6830), as the
AGENTS.md "Durable encodings" rule requires. SPEC 4 has the normative rule for
how an update of a number is read; `counting.rs` describes both encodings.

## Old form

Neither record exists. Builds before the change read an update of a counter
that came after a store's first schema as a plain number once the store was
reopened, and read a number that versions declare differently by one version
for every writer. History doesn't show which versions they stored wrongly.

## New form

Storage format stays 1 (`format::STORAGE_FORMAT`). Both records are additive,
and an open writes neither.

### Encoding `counter_totals.v1` (an authority)

`_jazz_counter_totals_v1 (first INTEGER PRIMARY KEY, last INTEGER NOT NULL)`:
inclusive ranges of the store's commit seqs.

- An update of a number that older builds may misread lies in a range when a
  build that knows better stored it, reading it by the version its link
  declared. One outside every range may hold a change where a total belongs.
- **A range does not prove that a value is right.** The update may have counted
  on from a value that was already damaged, or come from an older client that
  made it under another version than its link's. A repair has to follow each
  row's history from before the range.
- The table is created with the first such update. Each open adds a range of
  its own at its first such update and moves that range's `last` along. It
  never extends an earlier range, since an older build may have written in
  between.
- Nothing reads the ranges yet. A later report and repair of damaged values
  needs them, and they can't be worked out afterwards.

### Encoding `pending_versions.v1` (a replica)

The row `_jazz_meta (k = 'pending_versions.v1', v)`. `v` is a BLOB of 24-byte
entries by strictly ascending tx:

| Bytes | Content                     |
| ----- | --------------------------- |
| 0–7   | a local tx, u64, big endian |
| 8–23  | the id of a schema version  |

Pending commits from an entry's tx up to the next entry's were made under its
version. The row is written in the transaction that stores a pending commit,
when the last entry doesn't already say so. Entries that no pending commit
needs are dropped with the next write of the row. A blob that is cut short or
out of order fails the open as an unsupported store.

## Upgrade path

- **Server:** a store without the table has no ranges. Values that are already
  wrong stay as they are, and a counter counts on from them.
- **Client:** a pending commit without an entry was made by an older build,
  under a version nobody recorded. It is sent, unless it updates a number that
  the versions the client knows disagree on. Then it is refused, also when only
  Jazz was upgraded and the app's version stayed the same. The rejection has the
  reason `outcome_unknown`, since the server may have applied the update before.

## Downgrade and mixed builds

An older build opens the store, leaves both records alone, and reads and
writes counters as it did before.

- **Server, back and forward again:** what the older build stores lies outside
  every range. The next open here starts a new range.
- **Client, back and forward again:** a commit an older build made after an
  entry is taken for that entry's version, since nothing tells them apart. If
  the app's version changed in between, the server can read that update
  wrongly, as it could before this change.

## Receipts

- `counting::tests::pending_versions_keep_their_encoding`: the blob, byte for
  byte, and that cut or unordered ones are refused.
- `counters_across_versions::the_pending_versions_row_is_pinned`: the row as a
  client's file holds it. One written by hand decides whether the commit is
  sent.
- `counters_across_versions::a_failed_commit_loses_no_pending_version`: a commit
  that fails takes its entry with it, and the next one records it again.
- `counters_across_versions::the_counter_totals_table_is_pinned`: the table's
  SQL. A range written by hand is kept by the next open.
- `counters_across_versions::the_core_records_where_later_counters_hold_totals`:
  one range per open, none written by an open or an insert, and none for a
  counter of the first schema.
- `counters_across_versions::a_pending_update_of_an_older_build_to_a_disputed_number_is_refused`:
  a pending commit without an entry, after only Jazz was upgraded.
- `counters_across_versions::versions_of_settled_commits_are_dropped`: entries
  no pending commit needs leave the row.
- By hand, with published 2.0.0-beta.11 clients: one server store went from
  beta.11 to this change, to a build with jazz#6811, to beta.11 and back to
  this change. Every build opened it and took writes. The older builds left
  the range as it was, and this change then added a second one.
- **Open:** the same with published 2.0.0-beta.12, and a client's store going
  back to a published build.
