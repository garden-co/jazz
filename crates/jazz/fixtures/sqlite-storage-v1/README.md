# SQLite storage format 1 corpus

What an alpha.60 user has on disk: SQLite files written by Jazz storage
format 1 (`jazz::format::STORAGE_FORMAT`), gzip-compressed and base64-encoded.
Once alpha.60 ships they are immutable: a change that a format-1 file would
not read bumps `STORAGE_FORMAT` and adds a new corpus beside this one, and
never rewrites these. Until then format 1 is still moving, so such a change
re-runs the producer and re-pins the hashes here and in the test instead
(for example: enum columns stored as tags, per-write timestamps on the wire changed how pending uploads
are stored, a rejection's reason name changed how fates are recorded,
pending uploads moved from one encoded message to a row per op, and
watermarks became per-sequencer rows).

- `server.sqlite.gz.base64`: an authority (WAL, default page size). SHA-256 of
  the SQLite file `d47da977328c19bdead4d6eefa5c706f234ded153b2095cc2a26a3b736e54232`.
- `client.sqlite.gz.base64`: a client replica that synced with it. SHA-256
  `544e4b09a34b75703140aa4b301aa3b50eaeb2be8c9857740518542564c5e4a1`.

Producer: `produce_sqlite_storage_corpus_v1` in `crates/jazz/tests/storage_corpus.rs`
(ignored; `JAZZ_WRITE_SQLITE_STORAGE_CORPUS=1`). It wrote, with fixed row ids,
nodes and write times:

- `projects`, `documents` (reference, indexed title, a 300 KiB chunked large
  value, bytes, a defaulted column, a defaulted enum stored as tags in
  `_jazz_enum_tags`) and `drafts` (branched by `branch_id`);
- two interned authors, updates (history versions), a soft delete and a row
  on a branch;
- a client text edit to `documents.body` (text-merging) that the server
  merged with its own concurrent edit, so its history keeps the client's
  write as sent (`_state` bit 2, at `_clock` = minus the commit's position);
- a client that synced `projects` and `documents`, wrote one row that
  settled, one stamped far ahead of the server's clock that the server
  rejected (so `_jazz_transactions` keeps a rejected fate with its reason name),
  then two writes (an insert and an update) and a serializable transaction
  that read one project and inserted two, none of which reached the
  server: its pending uploads, the last one stored as two op rows and a
  read row;
- a row of `drafts` on a base branch that the draft branch overrides with a
  version the client may not read: the client's view of the draft over that
  base hides the row, so the client keeps a marker of it in `_jazz_withheld`;
- then the server activated a second schema version that renames
  `documents.title` to `heading` (a stored-names lens) and wrote under it.

The receipts that read it back run by exact name in `dev/gates/storage-compat.sh`.

The greenfield removal of `_jazz_shadow` regenerates this format-1 corpus
in place, without a migration or format bump. Pending writes recover their
upstream baseline from the current row or the newest history version below
the replica's local sequence range. Eviction removes current and historical
versions so reopening cannot restore an evicted baseline.

Dropping the large-value key columns (`$k:<column>`) and `_jazz_lv_scratch`,
when queries stopped reading chunked values' content, regenerated it the same
way.

Replacing the authority's `_jazz_text_in` side table with as-sent history
versions, when `documents.body` became text-merging, regenerated it the same
way.

Keeping the deploy catalogue as typed rows (`_jazz_versions` numbering the
admitted versions, `_jazz_names` keyed by that number, `_jazz_stored_columns`,
and `_jazz_schemas`, `_jazz_lenses` and `_jazz_permissions`) regenerated it
the same way.

Moving a commit's bases, access proofs (formerly sources) and deltas onto its
ops, so each pending op is stored with them and `_jazz_pending_items` keeps
only ops and serializable reads, regenerated it the same way.

Replacing a pending commit's `author` and `session` fields with one `acting`
enum (`Own`, `Attributed`, `Session`), which changes the encoded
`_jazz_pending` header, regenerated it the same way. A pending row in the
earlier layout is refused as an unsupported storage format, never misread.

Merging `_jazz_applied` and `_jazz_settled` into one `_jazz_transactions`
table keyed by an interned node code (`_jazz_nodes.n`) regenerated it the
same way.

Deleting a settled commit's pending rows in one statement (the
`_jazz_pending_forget` trigger on `_jazz_pending`, with
`_jazz_pending_versions` now created on open) regenerated it the same way,
adding the serializable pending commit above so the per-op layout is
pinned with more than one op and a read.

Hiding branch-view rows whose head version the reader may not read added the
client's `_jazz_withheld` table (created on the first hidden eviction) and
gave `drafts` an `owner` column and a read policy, which regenerated it the
same way, and re-pinned the browser corpus (whose producer hides a note the
same way). A storage change re-pins this corpus and the browser corpus;
`server-data-dir-v1` is re-pinned only when an authority's bytes change (an
authority never writes `_jazz_withheld`, and that producer is not
byte-deterministic).

Storing every version at a position `(_n, _seq)`, `_n` being the code of the
node that numbered it (0 for the authority; a replica's own writes at its
node's code instead of a reserved local seq range), regenerated it the same
way. It adds `_n` to every row and history table (history keyed by
`(id, _b, _n, _seq)`), `sn` to `_jazz_transactions` and `node` to
`_jazz_lv_via`.

Naming a pending commit's tables and columns by stored names, so a commit no
longer depends on the schema version that wrote it, dropped
`_jazz_pending_versions` and re-encoded the pending ops and serializable reads
(a read now names the version its query is in), which regenerated it the same
way.

Giving a replicated insert the backwards defaults of the columns its writer's
lineage dropped, and a replicated upsert the cells it writes only if it
creates its row (`created`), changed the encoded pending ops, which
regenerated it the same way.

Ordering unsettled versions last-writer-wins by their commits' clocks gave
each pending commit's header a `clock` (its writer's commit clock), which
regenerated it the same way.

Replacing the `(_n, _seq)` pair with one scalar position `_t` (below
2^53) regenerated it the same way. `_t` has two kinds: accepted (the
authority's position, below 2^52) and pending (`1<<52 |` the commit's HLC
as this store took it; a relay bounds a writer's clock to its own plus
500 ms). Every row and history table has `_t` in place of `_n` and `_seq`,
with index `__by_t`, and `_w`: a pending version's writer (its 16-byte node
and 8-byte big-endian tx), `X''` for an accepted version. History is keyed
by `(id, _b, _t, _w)`, so two writers' versions at one `_t` both stay.
`_jazz_transactions` is `(n, tx, t, result)` (index
`_jazz_transactions_by_t`), `_jazz_lv_via` has `t` in place of
`node`/`seq`, `_jazz_watermarks` is one `through` per key, the sequencer
tables are gone, and a pending commit's `clock` is its commit HLC.

Giving the reserved row columns descriptive names regenerated it the same
way: `_b` is `_branch`, `_t` is `_clock` (index `__by_clock`), `_w` is
`_writer`, `_st` is `_state` and `_cols` is `_touched`; `_base` keeps its
name. History is keyed by `(id, _branch, _clock, _writer)`.

Replacing BLAKE3 with SHA-256 everywhere Jazz used it (large-value
object hashes are now plain SHA-256 over the node's encoding, so an object
store can verify a presigned upload against the node hash itself; schema
hashes, schema version ids, stored column and table names, and derived ids
are SHA-256 too) regenerated it the same way.

Resuming reads from where they settled regenerated it the same way:
`_jazz_watermarks` is `(key, through, context)`, where `context` is the
digest of the permissions bundle and claims the result was read under
(`NULL` for a session with neither, as every session here is).

Storing pending uploads as rows shaped like the rows they write, instead of
encoded sync messages (`_jazz_pending` with named columns, one
`_jazz_pending_ops` row per op, one `_jazz_pending_cells` row per written
cell with its kind and a native SQLite value, `_jazz_pending_deltas`,
`_jazz_pending_reads` and `_jazz_pending_read_rows`; the retry store's
`_jazz_rejected_ops`, `_jazz_rejected_cells` and `_jazz_rejected_deltas`
in the same layout), regenerated it the same way and re-pinned the browser
corpus, whose store an open now gives the `_jazz_pending*` tables (the
retry store's tables appear with the first refused commit).

A history truncation that rewrites long values added the `_jazz_lv_form`
table, without a format bump and without regenerating this corpus: the first
truncation that needs the table creates it, and opening a store doesn't. Its
rows name, for a rewritten cell (`tbl`, `id`, `key`, `col`) and the tree it
became (`root`), the forms replicas may still hold: how many edits one has
(`count`), and where the last of them ended in bytes (`last`) and in UTF-16
units (`last16`). `truncated_long_values.rs` pins them. An older version
ignores the table: it reads, writes and truncates the store, but refuses
replicas' edits over such an earlier form. After it changed a value the rows
no longer name that value's tree, and this version ignores them.

A replica that receives such a truncation added two tables in the same way,
created by the first one that needs them: `_jazz_lv_tidy_row` names the rows
(`tbl`, `id`, `key`) whose values it has yet to store fresh, and
`_jazz_lv_tidy_epoch` the shared epochs (`id`) it has yet to trim, each with a
row that named it (`tbl`, `row`). Both are empty once that is done.
`truncated_long_values_on_replicas.rs` pins them. An older version ignores
them, and a newer one goes on with them.
