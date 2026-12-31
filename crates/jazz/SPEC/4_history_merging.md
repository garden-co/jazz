# jazz — Specification · 4. History, domination & merging

## Overview

jazz keeps full edit history. A row's stored state is a DAG of immutable versions,
and its "current" value is computed from the versions a node knows. This chapter
defines that version DAG, the domination rule that selects current content,
the merge semantics for concurrent writes, and the separate deletion layer. It
builds on the transaction lifecycle of chapter 3 and supplies the currentness
model used by reads (ch. 5) and sync (ch. 8).

Invariant digest:

- `INV-HIST-1`: A row version that lists a parent MUST dominate that parent for content-current selection when both versions are present in the same layer.
- `INV-HIST-2`: Among content heads not dominated by known parents, the current content version MUST be the head with the greatest made-at/`TxId` sort key.
- `INV-HIST-6`: A merge version MUST dominate all of its parent heads and become the current content winner when present and accepted.
- `INV-HIST-8`: For a plain (`MergeStrategy::Lww`) column and for `_deletion`, Core MUST apply each accepted write to the row's post-image as a patch in the order it accepts the writes: every cell the write authored takes the write's value (last arrival wins), every cell it did not author keeps the row's value, and nothing a write authored is dropped. Concurrent writes to different cells of one row therefore all apply, and a write that does not author `_deletion` keeps the row's deletion state, so an edit made over an image older than an accepted delete leaves the row deleted.
- `INV-HIST-9`: `MergeStrategy::Counter` MUST be declared only on non-nullable integer user columns.
- `INV-HIST-10`: For `MergeStrategy::Counter`, a write MUST travel as its delta from the row image it was made over, and Core MUST add each accepted delta to the current value, so concurrent increments from the same base sum exactly. Core MUST reject a write whose delta would take the counter outside its column type's range rather than wrap, and a write that does not author a merge column MUST NOT replace that column's accepted ops with the writer's snapshot, also across schema versions.
- `INV-HIST-24`: A text-merging column (`MergeStrategy::Text`, `Markdown` or `Html`) MUST be declared only on a string user column, nullable or not, and MUST store a plain string or NULL; writes to it travel as plain values. A text edit (a write that names the value it was edited from) MUST be merged by the writer's own store before it is sent, as `merge3(edited_from, held, text)`, and is written as is when the store holds `edited_from`; among concurrent writes only Core merges: when a version before the write that its writer never saw (§4.6) authored the column, Core MUST three-way merge the value its writer last saw of the column (the newest commit on its chain that authored the column, as that commit sent it, or else the accepted version the chain was built on), the value it holds and the write's value at token boundaries (a word both sides typed into is cut into whole characters): changes to disjoint parts of the base all apply, a change both sides made applies once, inserts at one point apply in seq order, overlapping pure inserts and deletes union (as do one side's inserts with the other's replacements), and of two overlapping replacements the write sequenced later wins. Each side's diff against the base first keeps in place the heaviest in-order run of word tokens that occur once on both sides; a block of at least three words one side deleted and reinserted elsewhere is a move, and the other side's changes inside it apply to the moved copy. Whitespace inserted at the very end of the value goes after other inserts there, and in an HTML column the merge drops tags it left unmatched, keeping their content. Otherwise, or when the merge would spend more than a fixed budget of diff steps, the write's value stands as sent. On a nullable column a NULL base merges as the empty string, and a write of NULL or a write over a held NULL stands as sent: the later write wins the whole value. For a version whose value a merge changed, Core MUST also keep that version as its writer sent it, flagged as sent in its state bits, and MUST NOT list, sync or read it as a version. Each text-merging column merges with the merge-function version (`MERGE_FN`) pinned for it. As the one exception, a text strategy MAY also be declared on the stored `bytes` column of an encrypted text column (E2EE §1.5): there Core makes the same decision from metadata alone but never merges; where it would, it accepts the write as sent, keeps no as-sent version, and records a pending mark in `__e2ee_merge_resolutions` (E2EE §5.7).
- `INV-HIST-25`: A table MAY declare latest-only history retention. A retention change MUST be a version of its own that keeps its predecessor's compatibility id, schemas whose tables all keep full history MUST keep their `SchemaVersionId` and `SchemaHash`, and a write MUST prune by the version it was written under (its session's declared version, else its bundle's; a node's own writes by its own schema), so a write under a full-history version prunes nothing. A schema MUST fail to compile when a latest-only table declares `branchBy` or a text-merging column, and a deploy MUST be refused when it makes a table latest-only for the first time (some admitted version keeps it in full, none latest-only) without confirming that it drops history.
- `INV-HIST-26`: For each row of a latest-only table a node MUST keep its current version, the newest accepted version it superseded, and every version above that (its own or a relay's unsettled ones), and SHOULD drop the older accepted versions when it writes or receives the next one. Once a row's current version is an accepted tombstone whose commit wrote no content, the node SHOULD keep none of its accepted superseded versions. A value large enough to be chunked MUST be refused there with a typed not-supported error, since its chunks name versions the table drops.
- `INV-HIST-27`: A read of a table any admitted version declares latest-only that needs a version the table may have dropped MUST fail with a typed not-supported error or ship whole, never answer with another version; a subscription resuming over a latest-only input that changed since it settled MUST open fresh; and a write to a latest-only table is never maybe conflicting.
- `INV-HIST-28`: On the authority, the dedupe entry of an accepted commit that wrote only tables its version declares latest-only MAY be dropped once the same node's next commit is accepted; each node's newest entry, every rejected commit's entry and every cross-shard part's entry MUST be kept. A resend of a commit whose entry was dropped, at or below the node's newest dropped tx, MUST be answered as accepted without being applied again, a cross-shard part the shard still awaits MUST be applied instead, and a later write built on such a commit MUST be accepted as a blind write.
- `INV-HIST-29`: A replica's read of a latest-only table under per-query visibility (SPEC 8 §8.4) MUST read the table as the replica holds it rather than at its read's settled position, as a branch view does (a known limit): the table keeps no version to read back to.
- `INV-HIST-30`: A history truncation of a row (`Db::truncate_history`, authority only) MUST write, on every branch, a version of its own at a fresh position that keeps the row's cells and deletion state, authors nothing and is marked `HISTORY_DROPPED` (a state bit every later version of the row keeps), keep the version it superseded, and MAY delete every older accepted version. It MUST NOT drop a dedupe entry, and MUST be refused while a cross-shard commit holds the row or the row has changes not yet dispatched.
- `INV-HIST-31`: A write that authors a text-merging column, or carries chunked values as edits or trees over a version, to a row whose current version is marked `HISTORY_DROPPED`, whose writer's chain (§4.6) starts at a version the authority no longer holds, MUST be refused with reason `base_truncated`; any other write over such a base MUST apply as a blind write.
- `INV-HIST-32`: A row erasure (`Db::erase_rows`, authority only) MUST, on every branch of each listed row and of its encrypted text-merge rows (E2EE §5.7), delete every version the authority keeps and leave one tombstone at a fresh position: deleted, without content, every stored cell NULL, marked `PURGED`. It MUST NOT drop a dedupe entry, and MUST be refused for a table with `branchBy`, and while a cross-shard commit holds the row or the row has changes not yet dispatched.
- `INV-HIST-33`: Core MUST refuse every write of an erased row (an insert, update, delete or restore of its id, from any node, merged or not) with reason `row_erased`, taking its commit with it, and MUST answer a session that may not read the row as for a row it does not hold.
- `INV-HIST-34`: An authority MAY purge a deleted row of a table whose deleted rows it purges (superseded space-key deliveries only), removing its tombstone and every history image together, and only once its delete position is at or below the position of the store's wall clock less the purge horizon, in a tick's purge pass that runs after that tick's fanout. A replica MUST NOT purge.
- `INV-HIST-35`: Once an authority purged a row of a table, a read that would need it MUST NOT be answered without it: a read resuming from a `since` below the table's newest purged delete MUST open fresh, a read at a cut below it MUST be refused (a conflict in a serializable transaction, a permanent query error otherwise), and a history read of the table MUST be refused.
- `INV-HIST-11`: Content and deletion state MUST be separate layers; content writes MUST NOT change the deletion register, and a current `DeletionEvent::Deleted` MUST hide the content-current row until a current `DeletionEvent::Restored` reveals it.
- `INV-HIST-12`: Accepted globally settled versions that become per-layer winners MUST be reflected in `jazz_{table}_global_current` or `jazz_{table}_register_global_current`.
- `INV-HIST-13`: Re-ingesting the same commit unit with identical version rows in a different order MUST be idempotent and MUST NOT create a conflict.
- `INV-HIST-14`: Rejected transactions MUST NOT appear as accepted row-history entries and MUST NOT participate in currentness/domination.
- `INV-HIST-15`: Core's post-image MUST be a deterministic function of the accepted writes in seq order: no wall clock, writer clock or other node-local state enters a merged value. Concurrent writes to different cells give the same post-image in any seq order, counter and set ops commute, and when two writes change one plain cell the one Core sequences last keeps it.
- `INV-HIST-17`: Content and deletion history MUST remain independently immutable and independently selected; a combined current row is a derived cache over their winners and MUST be reproducible from retained histories after restart or rebuild.
- `INV-HIST-20`: Core MUST resolve a write's base or refuse the write: a pending predecessor is named by its writer's transaction id, and one of the sender's own node MUST be an older transaction of it, otherwise Core MUST refuse the write; a predecessor of another node counts only over a trusted link or for a node the link's identity writes as, and Core MUST reject a write built on any other, or on one it never received, alike (`predecessor_rejected`), so a base cannot probe for another identity's commits; it never substitutes another predecessor. Core MUST NOT wait for a pending predecessor it holds no fate for (unknown there, or held as a relayed or recovered Pending unit): such a predecessor never arrives, and Core MUST reject the write as built on a rejected write. A write chained on a predecessor parked at Core for a missing schema MUST park behind it and be decided after it, for a bounded wait: once the predecessor has been parked that long, Core MUST decide the write as written, as for a predecessor that never arrives. A write built on a rejected write is rejected too (`predecessor_rejected`, §4.6).
- `INV-HIST-21`: Whether a write maybe conflicts MUST be derived from the row's accepted history and never stored. A write's base is the version of the row it was built on: an accepted seq, or an unsettled commit (resolved at the authority to the seq it landed at). Its writer saw every version up to a base seq, or a base commit's version and everything that version saw, down the chain. A write is maybe conflicting iff it has a base and an accepted version of the row before it is one its writer never saw; inserts and blind updates are never maybe conflicting. Its conflict analysis MUST be those missed versions whose authored columns overlap the write's. A value-merging column MUST merge a write with its base version's value only when a missed version authored that column, and otherwise keep the write's value as sent.
- `INV-HIST-23`: One writer node's commit units MUST reach the fate authority in the order they were written, on every link, and Core MUST decide them in arrival order. The order a writer's writes were written in is their `TxId` order: a writer MUST mint a write's `TxId` when the write takes its place in the writer's order (its owner's mutation queue, which publishes one write at a time in that order), never later, so `TxId` order, local commit order, upload order and recovery's `TxId`-sorted replay agree. A writer's link MUST NOT upload a write ahead of an earlier write of the same node that it holds back (for example while a large value waits out a rate limit); other writers' uploads are not held back. A write that reaches Core after Core accepted a newer write of the same node to the same row is a protocol violation: Core MUST reject it with a `MalformedCommit` reason and MUST NOT apply it.
- `INV-HIST-18`: A version parent MUST identify an exact prior version of the same physical table, branch key, row, and content/deletion layer; it MUST NOT encode a cross-row transaction dependency or a dependency between the content and deletion layers.
- `INV-REF-1`: A read MUST compose its layers by one rule: the top layer holding a row supplies it whatever its stamp, each layer masks the layers below it before any predicate or relational operator, and content and deletion registers are each stacked by that rule independently.
- `INV-REF-2`: A read's refs MUST follow its tier: `Global` reads origin alone; `Local` and `None` read the local delta over origin.
- `INV-REF-3`: A layer narrowed by an access path MUST mask lower layers by a relation exact under that narrowing (its own rows only when one row-id prefix bounds every layer; otherwise its presence, read without the access path: the local delta's presence over origin under an index, read whole or by origin's candidates' row ids, whichever reads fewer rows; the head's presence read by the base candidates' row ids over a branch view's base), and an indexed branch-view read MUST read each content layer only under the index prefix and each deletion-register layer only for the content candidates' row ids.
- `INV-REF-4`: No stored or sent byte MUST encode that a write's unsettled base is its writer's own: a base names an unsettled commit by its writer's id (only the sender's own may go by how far back it is), and each relay renames bases into names its upstream knows. A replica shows its pending writes over each newer settled image it receives, but a write over a pending write is built on that write alone and never claims the settled images shown under it.
- `INV-REF-5`: A node MUST store its local ref only as the sparse delta over origin: committing, rebasing and settling a pending write MUST NOT store a copy of the origin image it overrides, and a read MUST mask origin by the delta itself.
- `INV-TX-6`: A write MUST carry the base of the row image it was made over (§4.6). Core orders writes by its own seq, never by writer clocks: a write overrides every value accepted before it whatever its clock, and Core does not reject a write because the writer's clock is behind.

## Details

### 4.1 The version DAG

A row's history is modeled as a directed acyclic graph of **row versions**. Each
version is identified by the `TxId` that wrote it and names zero or more direct
`parents` (ch. 2). Every parent resolves to the same physical table, exact branch
key, `RowUuid`, and content/deletion layer as its child (`INV-HIST-18`). Thus
`parents` are history edges only: mergeable transactions have no general
dependency graph, and content does not parent deletion or vice versa. On the linear-history line
below, serializable first-committer-wins compares each write with the row's
accepted versions on its branch key, content and deletion alike (ch. 3 §3.7,
`INV-TX-20`). Ordering is based on `TxId.time`, the HLC input, with the full
sort key `(time, node)` used for deterministic tie-breaking.

On the linear-history line versions carry no parents, and Core's seq, not
the writer's clock, orders accepted writes: each write applies over what
Core accepted before it (`INV-TX-6`, §4.6). A write names the row image it
was made over, its **base**, so history can tell whether it was made over
the row's latest accepted image. Core no longer rejects a write as
`CausalityViolation`, and no clock value takes part in a merge.

A version **dominates** the parents it lists, and by transitivity it dominates
their ancestors. When both a version and its parent are present in the same
layer, the parent is not a content head (`INV-HIST-1`).

### 4.2 Selecting the current content version

Current content is selected from the frontier of known, non-dominated content
versions. These frontier versions are the **content heads**: versions that are
not dominated by any known version in the same layer. Among them, the current
content version is the head with the greatest `(time, node)` sort key
(`INV-HIST-2`) — **argmax by HLC, not by arrival order**. Any two nodes that know
the same versions therefore compute the same winner regardless of delivery order.

The rule is scoped to the node's _known_ history. Downstream nodes may hold
shallow or partial history and must not assume completeness (ch. 1, principle
4). The precise statement is: at most one content-current winner exists per
`(row_uuid, layer)` among the node's known non-rejected versions; the visible row
may still be absent (§4.4).

Current reads use this rule without walking the whole row history. `Global`
reads resolve the known current winner from the global-current overwrite tables
(§4.5, `INV-HIST-12`). `Local`/`None` reads start from that direct global base and
overlay only the small set of local versions ahead of global settlement. When no
versions are ahead of global settlement, local hydration is flat in the number of
current rows, not proportional to history depth. The overlay still applies the
same known-history domination and argmax rules (`INV-HIST-1`, `INV-HIST-2`); it
is a bounded currentness computation over the ahead set, not a history scan.

### 4.3 Merging concurrent writes

On the linear-history line there are no merge heads and no merge versions.
Core sequences every accepted write and merges it into the row's post-image
as it accepts it; the post-image is what Core stores and ships. Clients and
local persistence relays preserve authored patches, sync them to Core, and
store Core's post-images when they arrive; they never merge on Core's behalf.

The cells of a post-image are computed per column. A plain column
(`MergeStrategy::Lww`) takes a write's value iff the write authored it; the
write Core accepts last wins (`INV-HIST-8`, §4.6). For example, from a row
`{title:"a", body:"b"}` at seq 5, two writes both made over seq 5, `A`
setting `title="x"` and `B` setting `title="y", body="z"`, give
`{title:"y", body:"z"}` when Core sequences `A` first. `B` is then maybe
conflicting (its base, seq 5, is not `A`'s seq, the record before it), and
its conflict analysis names `A`, which also authored `title`. Sequenced the
other way the row is `{title:"x", body:"z"}`, and `A` is the maybe
conflicting write.

Counter columns use delta summation instead of last-writer selection. The counter
strategy (`MergeStrategy::Counter`) may be declared only on non-nullable integer
columns (`INV-HIST-9`, ch. 2). A counter write travels as its delta from the
row image it was made over, and Core adds each accepted delta to the current
value (`INV-HIST-10`). Concurrent increments therefore converge to the exact
total: from a base of `10`, a concurrent `+3` and `+5` merge to `18`, not to a
single last-writer value. The difference of two values of a `width`-bit type
lies in `-(2^width - 1)..=2^width - 1`, so the delta is carried as its
two's-complement value one bit wider than the column's type: the op cell holds
its low `width` bits in the column's own integer type, and the patch's
**counter signs** hold its sign bit. Every single write of an in-range value
is therefore expressible, an unsigned decrement and a change across the whole
type included (a `U8` set from `200` to `1` travels as low bits `57` with the
sign set, i.e. `-199`, never `+57`). Counter signs are a byte string, bit `i`
(least significant first) belonging to the `i`-th counter column of the
version's authored table in schema order; they are empty when no op is
negative, carry no trailing zero byte, and are always empty on a settled
image. They travel as `VersionRecord.counter_signs` on the wire and as the
history field `counter_signs` (after `authored_columns`); a non-canonical value is rejected at ingest. Core never wraps: when adding an op to the
row's current value would take the column outside its type's range (below `0`
or above the maximum for an unsigned type, outside `MIN..=MAX` for a signed
one), Core rejects that write with a `MalformedCommit` reason naming the
counter and the out-of-range sum, and the counter keeps its value. From `1` on
a `U64` counter, two concurrent `-1`s settle the first to `0` and reject the
second. Which of two such concurrent writes is rejected depends on the order
Core sequences them; accepted ops still commute (`INV-HIST-15`). A redelivered
commit unit is the same transaction
and is not applied again, so a retried increment counts once (`INV-EDGE-16`).

Nothing in a write tells a counter's delta from a plain number, so an update of
a number reads by the schema version it was made under. Where every admitted
version that declares the column agrees on whether it counts, that is the
reading, for a core that runs under its genesis and after a reopen too. Where
they disagree, Core reads the update by the version its session writes under,
and refuses one whose version is not known (a cross-shard part). A commit
names no version: its link's `Join` does. So a client or a relay refuses, with
the column and the reason, an update made under a version that reads the column
otherwise than the one its link declares: a relayed session's, or one made
offline before the app moved to another version. Its reason is
`outcome_unknown`: the refusing store cannot tell an update that was never sent
from one Core applied whose fate was lost, and sending it again to find out
would have Core misread the first kind. Clients before 2.0.0-beta.13
do not, and Core reads what they send by their link's version (a known limit).
Inserts say their number whole in every version. An upsert is read like an
update, also where it created its row on the client: the row may exist by the
time it arrives. A set written to a g-set
column is whole too, so there a version that merges wins, as for text.

Two records keep this across reopens, both additive: an older build ignores
them, and the storage format is unchanged.

- `pending_versions.v1`, a replica's row of `_jazz_meta`: the versions its
  pending commits were made under, as 24-byte entries by ascending local tx (a
  big-endian u64 tx, then the 16-byte version id), each holding up to the next.
- `counter_totals.v1`, an authority's table `_jazz_counter_totals_v1 (first,
  last)`: the seq ranges in which it stored updates of numbers that builds
  before [#6810](https://github.com/garden-co/jazz/issues/6810) could misread.
  Such an update outside every range may hold a delta where a total belongs.
  One inside a range was read by the version its link declared, which does not
  make its total right: it may count on from a damaged value, or come from a
  client before 2.0.0-beta.13 that wrote it under another version.

Text-merging columns merge concurrent edits to one string. The text
strategies (`MergeStrategy::Text`, `Markdown`, `Html`; `text`, `markdown`
and `html` in the DSL) are opt-in and may be declared only on string
columns, nullable or not, or on the stored `bytes` column of an encrypted
text column (below; `INV-HIST-24`). The column stores a plain string, inline or
as a large value (ch. 19), and a write to it travels as its plain value.
Only Core merges concurrent writes; replicas apply a pending text write as
sent, like any patched cell, until Core's image arrives.

Core merges a text column by every version it admitted, not only its current
schema (a server core runs under its genesis). Where they disagree, a version
that merges text wins over one that does not, then `Html` over `Markdown`
over `Text`, then the newer merge function: a choice that depends neither on
the order the versions were admitted in nor on whether the store has reopened
since. It applies to every client's writes, whichever version they were made
under. So a text strategy a later version adds to an existing column takes
effect, and one it drops does not stop the column merging.
In a table any admitted version declares latest-only (§4.9) another
version's text strategy does not apply: a write there never merges, and the
table holds no chunked value, which a merging column makes of far shorter
texts.

An editor can write the column as a text edit (`LargeValueUpdate::TextEdit`;
`editedFrom` on `update` in TypeScript): its whole new text, and the value
it made it from, the one it last showed or wrote. Between a merged value
reaching the store and the editor showing it, a plain write of what the
editor shows would undo the newer value. So the store merges the edit
before writing it: held the column's current value (NULL read as the empty
string), base the value it was edited from, incoming the edit's text, by
the same merge as Core's, and writes the result as an ordinary write over
the value it holds. Edited from the value it holds, the text is written as
is. The named value must be the one the editor showed or last wrote: the
store keeps no memory of earlier edits to guess from, so an edit named from
a value that lags the editor's own keystrokes (a subscription a render
behind) applies those keystrokes again. The store decides only the value it sends: Core sequences it
like any write, so replicas cannot diverge. A text edit of a column that
does not merge text is refused with a schema error. Through a branch view
a text edit applies to the value the view shows, the head's or else the
base's, as `applyDiffs` does (ch. 19 §19.12).

Core reads what the write was built on from its base (§4.6). When no
version before the write that its writer never saw authored the column
(the common case: nothing concurrent, or a concurrent write to other
columns), the write's value stands as sent: no base is read and nothing is
diffed. Otherwise Core merges three values: the base, i.e. the column's
value the write's writer last saw of the column (walking its chain of
unsettled commits back to the newest that authored the column, at that
commit's value as it sent it, or else to the accepted version the chain
was built on: a commit that left the column alone holds Core's value,
which its writer never saw); the value Core holds; and the write's value.
The decision reads only the row's versions between the write's base and
the write's seq, one range read per history table keyed by branch, row and
seq, like the check of a write that arrives late (§4.6): if none of them
wrote the column the write takes the fast path, and if one did, the held
value and the writer's chain links lie in that same range, as does the
base: the newest chain link that authored the column, or else the cell of
the version the chain was built on. It never reads the row's whole
history. The decision is defined over that range: from the version at or
just below the chain's floor (or its lowest link, for a chain that ends
at a link with no base, which saw nothing before it) up to the write. A
version below a chain's lowest blind link is therefore not missed; merging
over it could only have left the write as sent, since the value held is
then the newest link's own. Likewise a write whose base is the very version
it lands over (a branch view's first copy over a base that has not moved)
takes the fast path: its merge could only give it back as sent. Both
rest on the merge giving back the write as sent when the held value is
the base, byte for byte, which every `MERGE_FN` guarantees (E2EE §5.7,
"Determinism").

A branch view's first copy (ch. 11 §11.4) names no version of the head, so the
row's history alone cannot tell whether it was merged. In a table that merges
text it keeps `_base` 0 when the head had a version by then, or a live base
one the writer never saw: a newer one than they copied, or one their own edit
of the base was merged with. Seqs start at 1, so 0 names no version. A write
whose chain ends at such a copy missed an edit, so it never takes the fast
path: it merges over the newest value its writer's own chain sent. Taken as
sent, it would undo what the copy was merged with. Known limit: when the copy
authored only other columns, the writer's next write of the text finds no base
there, so its value stands as sent.

The merge works as follows:

- each value is cut into tokens (words, single whitespace and other
  characters; for `Markdown` also delimiter runs, ordered-list markers and
  link destinations; for `Html` also tags and entities), so a merge never
  splits one. In scripts written without spaces (CJK, Thai and the like)
  and for emoji each character is a token; combining marks, variation
  selectors, skin-tone modifiers and zero-width-joined characters stay
  with the character they complete. Which characters form words is fixed
  by Jazz's own tables, not the toolchain's Unicode version, so every Core
  cuts a value alike. A `<`, `&` or `](` with no closer within a bounded
  window is a token of one character;
- a word (or number) both sides changed only by inserting characters into
  it, at any number of places, or only by deleting characters from it
  (typing into or backspacing in it) is cut into characters on all three
  sides before the diffs, together with the tokens that side turned it
  into (typing a space or punctuation into a word makes several), so two
  people typing into one word both keep what they typed, also once their
  earlier keystrokes have merged into it; letters typed at one spot of it
  interleave in seq order. The cut keeps each character
  whole, with the marks and joiners that complete it, and only words of
  scripts whose letters stand alone (Latin, Greek, Cyrillic, Armenian,
  CJK, kana, Hangul syllables) are cut: a word joining letters with vowel
  signs or viramas (Devanagari, Arabic and the like) merges whole. A word
  only one side typed into merges whole too, to the same result. When the
  diffs of the cut values would exceed the budget, the word-level diffs
  stand;
- each side's changes are diffed against the base, and both apply where
  they touch disjoint tokens; a change both sides made identically applies
  once (near-identical concurrent inserts both apply, as in diff3);
- inserts at one point apply in seq order, the held value's first;
- where changes overlap and each only inserts or only deletes, or one side
  only inserts, the deletes and replacements apply and the inserts are kept;
- of two overlapping replacements, the incoming write (sequenced later)
  wins that span.

A diff that would take more than a bounded number of edit steps to make
minimal splits where its search got furthest and diffs the rest on its
own: the result may be less than minimal, but stays fine-grained, so a
heavily edited value loses no side's edits to the bound, and merging costs
time linear in the value's size times the bound.

A merge may also spend only a fixed budget of diff work, counted in search
steps (each diagonal a diff search visits and each token it slides over;
`MERGE_WORK_BUDGET`, 100 million: a 1 MB value with 10,000 scattered edits
a side takes about a fifth of it). A merge that would spend more stops,
and the write's value stands as sent, exactly as the later write wins two
overlapping replacements. The budget counts work, not time, so every Core
reaches the same result; the conflict analysis reports the column as
overlapping either way.

From `The cat sat.`, a concurrent `The black cat sat.` and `The cat
slept.` merge to `The black cat slept.` in either order. When a merge
changes a write's value, Core also keeps the write as its writer sent it:
a hidden history row (in `__h`, at `_clock` = minus the
commit's position, so the commit keeps its one position, with bit 2 of `_state` set,
"as sent"), holding the version's cells with the merged columns at their
values as sent. A later write built on that commit (an offline chain) is
merged over what its writer saw: the chain walk's link is read from its
as-sent version when it has one, by the same lookup as an accepted base. A
later write of the same upload to the row was built on the earlier one as
sent, and merges over it the same way. An as-sent version is never a
version of the row: history reads, reads through a cut, conflict
analysis and sync all skip it (bit 2 set). Only a commit's sender builds
on it unsettled, and a sender's commits arrive in order, so once one of
its writes to a row is built on an accepted version (or on none), its
older as-sent versions of that row are dropped: a row keeps them only for
its writers' current unsettled chains. A merged write's value is checked
before the merge reads it, as an unmerged one's is (a descriptor naming
chunks its writer does not possess is refused, ch. 19 §19.4). A write built on a rejected commit is rejected
too (§4.6), so a base is always a value Core accepted. The merge is
token-level, not tree-aware: it keeps markup tokens whole but does not
check that merged markdown or HTML is well formed. Conflict analysis
(`INV-HIST-21`) stays column-granular, so concurrent writes to one
text-merging column are reported as overlapping even when they merged
cleanly.

Each text-merging column records the version of the merge function it
merges with (`MERGE_FN`), set from the app's default when the deploy
introduces the column. Core merges a column with its own version; a Core
that does not implement it refuses the write that needs the merge
(`WriteRejected`, reason `unsupported_merge_function`) rather than merge
by another version, and a deploy refuses a schema that pins one. A change
to the merge that alters any result is a new version, so a
value merges alike on every Core and every platform (E2EE §5.7,
"Determinism"). On a plaintext column a schema version may change it, since
only Core merges there. On an encrypted column it is part of the column's
sealed type and changing it needs a new column (E2EE §1.5).

On an encrypted text column (E2EE §5.7) the column is stored as `bytes`
and carries its strategy and `MERGE_FN` in the schema, so Core sees them as
for plaintext. Core cannot read the values, so it makes the same decision,
from the same metadata, and picks the same three inputs, but does not
merge. Where it would merge, it accepts the write at
its seq as sent, exactly like a write that took the fast path (no as-sent
row: the version already holds the value as sent), and inserts a **mark**
row into the system table `__e2ee_merge_resolutions` in the same commit
scope, naming the three inputs by version (and keeping what a commit that
wrote the cell more than once sent before its last write, over which
plaintext Core folds the merge). History gains nothing: no new
field, row or state bit. Key holders compute the merge and a client with
write access records it as a resolution row of the same table; every read
returns the merged (effective) value, so the outcome is that of the same
write to a plaintext column (`INV-E2EE-MERGE-1`, `INV-E2EE-MERGE-2`,
`INV-E2EE-MERGE-5`). Such a write is never held back or refused because a
merge is pending.

_Further invariants._ `INV-HIST-15` — the post-image is a deterministic
function of the accepted writes in seq order, with no clock or node-local
state in merged values; concurrent writes to different cells and
counter and set ops commute, and on a cell two writes both change the last one
Core sequences keeps it.

### Durable codec profile

Each persistent Jazz root declares one complete Jazz storage format:
`jazz.node-storage.v2` for clients, relays and Core; `jazz.catalogue-storage.v1`
for the independent server catalogue; `jazz.account-storage.v1` for the account
journal. All compose Groove's mandatory base codecs; node roots additionally
require `groove.durable-index.v2`. Auxiliary roots do not inherit node formats.

The manifest requires an exact inventory match before any ordinary record is
decoded or mutated. Groove treats Jazz identifiers as opaque metadata. Each
individual encoding still has a named byte contract, golden fixtures, and
rejection/reopen receipts in the encoding registry, but no separate persisted
Jazz marker. A change incompatible with a released root layout versions that
root's marker; changes within this unreleased storage-breaking batch are
consolidated into the same v1 contract. There is no physical epoch change.
Earlier per-family profiles are refused without migration. Some of these
encodings also change wire bytes; the wire version bump for them ships with
the alpha.60 release (`dev/proofs/storage-format-cleanup-compatibility.md`).

The server catalogue has no encoding of its own: schemas, lenses and
permissions are rows of the store's catalogue tables, with definitions as
canonical JSON text (ch. 10, §10.2). A public `UNION ALL` in a relation
policy is stored as its labeled form: each arm carries a UTF-8 label in
declared order. Labels are unique, NUL-free, and 1 through 4096 bytes, and a
deploy that breaks that is refused
(`crates/jazz-server/src/server/permissions_validation.rs`); a label is never
synthesized from an arm's position.

The native whole-root compatibility receipt is
`fixtures/native_storage_corpus.md` and its executable tests in
`node/tests/native_storage_corpus.rs`. It complements the per-family goldens:
the receipt pins one authority-issued catalogue snapshot, immutable and
current physical rows, transaction/merge metadata, and an indirect content
tree together through both SQLite and RocksDB. Current Jazz must first inspect
the committed backend store read-only, then open that same logical snapshot
without writes, materialize its content tree, and preserve it across a mixed
current-format write and a third-process reopen. Regeneration produces fresh
backend-owned candidate bytes which are copied/unpacked into independent roots
and put through that same full receipt before their checksums can be promoted;
only the logical pack is deterministic. This corpus is storage-epoch evidence,
not a compatibility decoder for pre-epoch-alpha roots.

Corpus regeneration stages candidates in implementation-owned private temporary
roots; a maintainer-supplied path is only a create-new publication destination.
Before verification and publication, the producer rejects path/root/dot and
symlink aliases and rejects a staged regular file that has the same stable
physical identity as the live SQLite image or any regular RocksDB member. This
is an accidental-alias guard for a trusted maintainer filesystem, not a hostile
concurrent-filesystem/TOCTOU security boundary. Existing output paths are never
overwritten: regeneration requires explicit deletion or a fresh output path.

### 4.4 Deletion as a separate layer

Deletion is modeled separately from content so that hiding and restoring a row do
not rewrite its content history. Deletion events live in their own register layer
(`VersionLayer::Deletion`) carrying `DeletionEvent::{Deleted, Restored}`, and a
version belongs to exactly one layer (ch. 2). A current `Deleted` event hides the
content-current row; a later current `Restored` event reveals it again; content
writes never touch the register (`INV-HIST-11`).

Physically, deletion history is one sparse, schema-independent relation shared
by all content lineages. Every event is keyed by stable physical table and
canonical branch key before row identity, so a seek for one branch-local row is
bounded to `(physical_table_id, branch_key, row_uuid)` and a branch-key scan
is bounded to `(physical_table_id, branch_key)`. It is not a universal scan
and it never identifies an branch-local row by `RowUuid` alone.

### 4.5 Global-current as derived state

Immutable history versions are the replicated source material. The separately
selected content and deletion winners are node-local derived inputs. The
per-lineage **combined current row** is then derived as:

```text
{ content_winner, deletion_winner, deletion_event, visible, projected_cells }
```

`visible` is true exactly when a content winner exists and the deletion winner
is absent or `Restored`. The current row is rewritten when either winning layer
changes; it must preserve both winner identities even while invisible. It is
not shipped and can be rebuilt atomically from retained accepted history. An
implementation may retain private per-layer helper indexes to make that rebuild
or ingestion cheap, but ordinary current reads consume the combined current
source and do not perform a deletion anti-join (`INV-HIST-17`).

The combined global-current table is the source of truth for `Global`
current-row reads and sync snapshots on a node that has observed the accepted
version. It carries only settled winner references and projected cells, so a
global current read is O(current) in the rows and values returned. Local
tiers use corresponding combined current state or a bounded overlay above this
base; neither rehydrates the global baseline from either immutable history.

_Further invariants._ `INV-HIST-13` — re-ingesting the same commit unit with its
version rows in a different order is idempotent and conflict-free. `INV-HIST-14` —
rejected transactions never appear as accepted history and never participate in
currentness or domination.

### 4.6 Last arrival wins (linear-history per-cell patch)

On the linear-history line Core applies each accepted write to the row's
post-image as a **patch**, in the order it accepts the writes: every plain
(`MergeStrategy::Lww`) cell the write authored, and `_deletion` when
authored, takes the write's value, and every other cell keeps the value the
row holds; merge-strategy columns (counters, sets, text) apply their ops in
seq order (§4.3). No timestamp takes part, no earlier image is rebuilt, no cell
is compared and nothing a write authored is dropped or set aside: on each
plain cell the **last write Core accepts wins** (`INV-HIST-8`,
`INV-HIST-15`).

A write still names the image it was made over (its base, below). Core uses
the base only to validate the write (`INV-HIST-20`); history uses it to
derive whether the write was made over
the row's latest accepted image, i.e. whether it **maybe conflicts** with
writes it never saw (`INV-HIST-21`).

**Base of a write.** Every row version a writer uploads over an image of
the row it held carries a **base**: the version of the row that image was.
It is one of:

- `Seq(S)` — the accepted version at seq `S` (the settled image the writer's
  node held, with no pending write of its own to the row over it);
- `Own { back }` — the writer's own newest write to the row that has no fate
  on its node yet, `back` transactions before this one: the writer saw that
  write as it sent it, and whatever that write was built on;
- `Commit { node, tx }` — an unsettled commit by its writer's id, as a relay
  names the commit that wrote one of its unsettled versions (below).

A replica shows its pending writes over each newer settled image it
receives, but a write over a pending write is built on that write alone
(`INV-REF-4`): it never claims the settled images shown under it, and only
Core merges concurrent edits.

A write with no base is an **insert**, or a **blind update** of a row the
writer's node holds no image of (it never loaded the row, or evicted it). It
applies like any other write and is never maybe conflicting.

The originator stores each pending write's base with it and uploads it
unchanged, so a resent write carries the same base.

**A write built on a rejected write is rejected.** When Core rejects a write
`P`, every write built on `P` (directly, or down a chain of writes each built
on the one before) is rejected too, with reason `predecessor_rejected`: its
image carried `P`'s values, and applying it would bring them back. How an app
retries such a chain is its own (`INV-HIST-21`).

**A write made over a repair does not share its refusal.** A repair (E2EE
§3.2) encrypts rows again and leaves their values as they were, so a write
made over one saw nothing that its refusal takes away. The same goes for a
serializable commit that read such a row. The store that uploads to Core keeps
such a commit, and what was committed after it, until the repair is decided.
If the repair was refused, a base or a read that names it names the version the
repair was built on instead. A relay does the same for its sessions, also for a
repair it refuses itself, and remembers what is beneath every refused repair,
also over a restart, since a session may write over one before it is told and
send that much later. A commit is marked as a repair by the entry 0 in its `own` list, which no commit has as
its seq; Core passes over it, as over any commit there that it does not know.
A marked commit with an op that names more than two bases, or whose bases take
more than 64 KiB, is no repair: it is handled as any other commit.

**Validating the base at Core.** For an incoming write `W` from node `N`
built on a pending predecessor `P` of `N`, Core refuses the write when `P`
is not older than `W`; a `P` of another node (a relay's session built on a
version another session wrote) Core must hold a record of (`INV-HIST-20`). Core never
substitutes another predecessor. A `Seq` base is not checked against the
row's history: it only feeds the derived analysis, where a seq the writer
could not have seen makes the write count as built on less, never more.

Core never waits for `P`. A writer's commit units reach Core in the order
they were written (SPEC 14: the Writes channel is one FIFO and every link
uploads the shared outbox in order), so when `W` arrives, `P` has either
reached Core already or never will:

- When Core holds no fate for `P` (it does not know `P`, or holds it only as
  a relayed or recovered Pending unit), `P` never arrives for a decision.
  Core treats it like a `P` it rejected: `W` is rejected too
  (`predecessor_rejected`).
- When `P` is parked at Core because its schema is not known yet, `W` parks
  behind it (an in-memory lookup) and is decided after it once the schema
  arrives (`INV-HIST-20`). The wait is bounded: once `P` has been parked for
  `PARKED_PREDECESSOR_WAIT_MS` (60 s) on Core's ingest clock, the next commit
  ingest decides `W` as written, as if `P` never arrived. If `P`'s schema
  arrives after that, `P` is late and refused (below), so a write whose
  schema never arrives costs only itself, not its writer's later writes.
  The ingest clock is the newest wall time any commit ingest has seen, held
  in memory with the parked units, and no timer drives it: on an idle Core
  `W` stays parked past the wait until the next commit ingest (or `P`'s
  schema) arrives, and a forward jump of Core's clock runs out every
  parked wait at once. A restart drops the parked units and the clock
  together; writers resend their pending writes in order and the waits
  start again.
- When `P` reaches Core after Core accepted a newer write of `N` to the same
  row, the order was violated. Core rejects `P` with a `MalformedCommit`
  reason saying it arrived after a later write of its writer, and does not
  apply it, so the row never goes back to an older image (`INV-HIST-23`).
  The check costs at most the writes accepted since `P`'s base, never the
  row's whole history:
  - It reads nothing more when the row's current image was written by `N`
    (compare its transaction time) or is `P`'s base.
  - When `P` has a base seq `B` and the row's current seq is `C`, it reads
    the key fields of the row's history records at seqs `B+1..=C`: one range
    read per history table, since history is keyed
    `(branch, row, seq, tx_time, node)`. `N` had seen `B` when it wrote `P`,
    so a later write of `N` lies there if anywhere.
  - When `P` has no base seq (an insert, upsert or restore made over no
    image of the row), it reads one per-row marker of `N`. When Core decides
    a write `W` of `N` chained on a predecessor `X` it holds no decision for
    (unknown, or stored Pending), it first records in the marker (the
    node-local direct record store `jazz_superseded_writes_v1`, keyed by
    physical table id, branch, row and node) that `N`'s writes to the row
    through `X`'s transaction time were passed over; a write of `N` at or
    before that time arriving later is late. Core records it before it
    applies `W`, and also when it refuses `W`. The physical table id is kept
    across table renames, so a marker recorded under one schema version
    guards writes made under another. The marker is exact for `P`: the
    first write of `N` Core accepted after `P` was written while `P` was
    still pending at `N`, so it was chained on `P` or on a later write `X`
    Core had not accepted either. If Core held no decision for `X`,
    applying the write recorded a marker at or after `P`; if Core had
    refused `X`, refusing `X` did, or one link further down the chain, down
    to the write chained directly on `P`. A chain over predecessors Core
    already decided (accepted or refused) records nothing and reads at most
    the predecessor's transaction.
  - Markers are not history. A Core rebuilt from history alone
    (`INV-HIST-17`) starts with none, so until a writer passes over a
    predecessor again, a write without a base seq that arrives after a
    later write of its node accepted before the rebuild is no longer
    refused as late; writes with a base seq keep the exact range check.
  - Markers are never collected. Row deletion leaves a restorable tombstone
    and keeps the row's history (except where an authority purges deleted
    rows, §4.9), so a late write to a deleted row must
    still be refused, and nothing removes a branch's rows. A marker is
    written only when a write passes over a predecessor Core never saw (a
    transport fault, or a parked predecessor), so their number is bounded by
    those events, not by write volume.

A `P` rejected locally before it reached Core (for example its large value
was not staged) therefore ends like a `P` rejected at Core: `W` is rejected
too. A writer's link keeps the order on its side too: while one
of its writes waits (a large value rate-limited or still uploading), none of
that writer's later writes goes up ahead of it; other writers' writes on the
same link go on.

**Patch rule (Core only).** For each plain cell `c` the write authored, and
for `_deletion` when authored, the post-image takes the write's value. A cell
the write did not author keeps the current value. A write without
`authored_columns` (a full image) authors every cell, `_deletion` included.
Merge-strategy columns apply their op whatever the bases.

The post-image keeps the incoming write's identity and seq (it is the row as
of this write), takes `updated_by` and `updated_at` from that write, so
`updated_by` is always the author of the latest write applied to the row,
and keeps `created_by` and `created_at` from the previous image. Two
concurrent writes that change one cell therefore resolve to the one Core
sequences last; concurrent writes to different cells all apply (`INV-HIST-8`,
`INV-HIST-15`).

**Edit after delete.** Deleting is writing `_deletion`; an ordinary update
does not author it. An update whose base predates a delete Core has already
accepted therefore leaves the row deleted: Core accepts it, its authored
cells apply to the post-image underneath the deletion (a later restore
reveals them), and its history record is kept. It is maybe conflicting by the
rule below, since the delete was accepted after its base. A write that does
author `_deletion` (a delete, a restore, or a full image) applies it like
any other cell: the last one Core accepts wins.

**Maybe conflicting (derived, never stored).** Whether a write may have
overridden values its writer never saw is derived from the row's accepted
history, not stored: there is no flag bit and no copy of an overridden
value (`INV-HIST-21`).

- **What a writer saw.** A write built on `Seq(S)` saw every accepted version
  of the row up to `S`. A write built on an unsettled write `P` (accepted at
  some seq) saw `P` and everything `P` saw, down the chain. It did not see a
  version Core accepted between what `P` saw and `P`: the writer only had
  `P` as it sent it.
- A write is **maybe conflicting** iff it has a base and an accepted version
  of the row before it is one its writer never saw. Its **resolved base
  seq** is the newest accepted version such that its writer saw it and every
  version before it.
- A write with no base (an insert or a blind update) is never maybe
  conflicting. Neither is a write of an offline chain that nobody else
  interrupted: each write of the chain saw every version before it. Once
  another writer's write lands between a chain's settled image and one of
  its writes, that write and every later write of the chain are maybe
  conflicting, not only the first: each overrode the row without having seen
  that write.

For example, carol, offline over the seed at `S`, writes `p1` (title, built
on `Seq(S)`) and then `w` (body, built on `p1`); dave's body edit is accepted
first, then `p1`, then `w`. `p1` is maybe conflicting with an empty conflict
analysis (dave touched only the body). `w` is maybe conflicting and its
conflict analysis names dave's write: `w`'s body overrode dave's, which
carol never saw, although the version right before `w` is her own `p1`.

A write's **conflict analysis** is the accepted versions before it that its
writer never saw whose authored columns overlap the write's (a full image
authors every column; `_deletion` counts as a column). A maybe conflicting
write whose missed versions all touched other columns has an empty conflict
analysis.

**Merging needs the same base.** A merge-strategy column that merges values
rather than ops (text, §4.3) merges a write with the version it was built on
only when a version the writer missed authored that column; otherwise the
write's value stands as sent, with no lookup. The base value is the column's
value in the version the write was built on (for a write built on `P`, `P`'s
value as accepted).

On SQLite a commit carries, beside its operations, the base of each row it
writes over an image its writer held (`WireBase`: the row, by the index of
the commit's first op that writes it and its branch key, and the version it
was built on as `BuiltOn`). A non-durable session (a worker's tab) may hold
its relay's unsettled version of a row (stored at its writer's pending
`_clock`) and send it as `Commit { node, tx }`, the commit that wrote it (the
relay's own, or another session's it carries). A
relay forwards a session's commit under the
session's own id, and renames every base into names its upstream knows
before it does: an upstream seq, the session's `Own` predecessor and the
session's own `Commit` stay (Core knows the session's commits by their
ids); its own unsettled version becomes `Commit { node, tx }` of the commit
that wrote it (its own, or another session's it carries), so Core never sees
a relay's own positions. It stays that `Commit` once it has landed: the
writer saw what the commit wrote, not what Core accepted before it, and the
seq it landed at would claim both (another user's concurrent words would
then read as deleted by the writer). A pending version of the relay's that is no commit of
its own (one from before the relay's store was reset) cannot be named
upstream: the write counts as built
on the newest version of the row the relay holds accepted upstream, so it may
be flagged over a version its writer saw but never the other way round. A
base on a commit the relay rejected rejects the write there
(`predecessor_rejected`). A `Commit` of another session's node that never
reached the relay (its store came back without it) may still come: that
session sends its unanswered commits again once it connects. So the relay holds
the commit built on it, and what its session sent after it (§8.2.1), for up to
5 seconds, once per node the session names. A base on one of the
session's own commits that the relay does not know waits as long at most, for
the upstream's catalogue on a live connection (below); not in a relay that has
no server.

What became of a commit the relay does not know, only the upstream can tell:
it may have landed before the relay lost its store. So the relay leaves that base as the session
named it, and uploads the write without applying it, as it does one whose rows
it lacks (§8.2). It refuses the write instead (`predecessor_rejected`) from a
session of another identity than its own, and where Core would take any base,
in a latest-only table (§4.9): the unknown commit could still arrive, land over
the newer write and replace it without a word to its writer. Which tables are
latest-only it knows only from its upstream's catalogue, so without one on a
live connection it refuses too. A table switched to latest-only between that
decision and the upload's arrival is a known limit.

Core resolves each base before it applies the commit: `Seq(S)` is the
accepted version at `S` (not checked against the row's history: a seq the
row never had only makes the analysis more conservative); `Own` and `Commit`
are where the named commit landed (`_jazz_transactions`), and one Core
rejected, or one of the sender's it never received, rejects the commit
(`predecessor_rejected`). Over a session link a `Commit` of another node
counts only for a node the link's identity writes as; one of any other node
rejects the commit the same way, whether or not Core holds it, so a base
cannot probe for another identity's commits. It keeps, in the version the commit wrote
(the row table and history alike), `_base`: the resolved `Seq` as is, or
the seq the named commit landed at negated, or 0 for a branch view's first
copy that landed over an edit its writer never saw (below); and `_touched`, the authored stored
columns as a bitmask over their positions in the row table (stored tables
only grow by `ADD COLUMN`, so a position never moves). A delete or restore
authors `_state`, the version's state bits (bit 0: its commit wrote no content;
bit 1: deleted; bit 2, in history only: a merged text write as sent, §4.3). An app column cannot take the name of a stored row column
(`id`, `rid`, `_branch`, `_clock`, `_state`, `_base`, `_touched`), nor `_partition`, the
partition a sharded deployment stores each row under (SPEC 15; an unsharded
store never creates it). `_base` and `_touched`
are NULL on every other replica and for Core's own writes: those are made over the current image, so they are never maybe
conflicting, and in another write's analysis they author every column. The
flag, the walk and the merge base are derived on demand
(`Db::write_conflicts` and `Db::merge_base`, behind the `testing` feature);
no public read API or TypeScript surface carries them yet.

**Across schema versions.** Core merges every write into the row one
physical column at a time, whatever schema version it was authored under
([#3899](https://github.com/garden-co/jazz/issues/3899)). The post-image is
laid out in the row's **union layout** (ch. 10 §10.3, "Union row cases"): the
columns of the schema version that maps the table and ranks last in the
catalogue order every node shares, followed
by every other column of the table's lineage that no lens path derives from
one of those (a column a newer schema dropped, or one a sibling schema
added). For each column of that layout:

- when the write authored the column it is carried on from (the same
  physical column, or one the lens path renames or transforms into it), a
  plain column takes the write's value and a merge column applies the write's
  op to the row's value;
- otherwise the column keeps the row's value. A column the current image
  does not hold yet (its schema came after the image was written) takes the
  value a reader of that column would derive through the lens path: the
  carried-on or copied cell, or the lens default.

A copy (`CopyColumn`) is a column of its own: a write of the source column
does not change the copy. `_deletion` and the identity and provenance rules
are unchanged. Counter range checks read the row's value of the counter's
physical column, so they hold across schema versions too.

Examples. v1 `todos {title, done}`; v2 adds `dueDate`. alice (v2) inserts
`{a, false, 10-01}`; bob (v1) writes `done = true`. The post-image is
`{a, true, 10-01}`: a v2 reader keeps alice's `dueDate`, a v1 reader sees
`{a, true}` ([#3562](https://github.com/garden-co/jazz/issues/3562)). If v2
instead also drops `legacy`, and bob writes `legacy = "x"` and `done = true`,
the post-image holds v2's columns with `done = true` and `dueDate` kept, plus
`legacy = "x"` as a union column; a v1 reader sees `legacy = "x"`, and a
later v2 write keeps it ([#3838](https://github.com/garden-co/jazz/issues/3838)).
A v1 write without the `likes` counter v2 added leaves `likes` at its
accepted value, and a v2 counter op applies over a row a v1 write created
(`INV-HIST-10`).

Core refuses a write with a `MalformedCommit` reason saying it is not
supported yet only when a cell it would carry into another physical column
is an enum value with no case in that column's enum.

**Only Core derives post-images.** A `FateUpdate` carries the fate and seq,
not Core's post-image; Core's post-image reaches other nodes in view updates
for the rows they subscribe to. An originator that receives the accepted fate
of its own write may settle it locally by applying its patch over the image it
holds with the same per-column merge (authored plain cells overwrite, merge
ops apply, every other column keeps its value), but that image is only a
prediction of Core's, and it replaces it with the authority's post-image at
the same seq when that arrives; only a newer seq keeps a stored row. The
originator never validates bases, and makes no prediction (keeping its stored
image, and failing nothing) when

- it already holds Core's image at a later seq: Core applies writes in seq
  order, so that image already counts the write, and applying it again would
  apply its merge ops twice and move the row back to an older seq;
- the prediction cannot be made over its stale image: a cell cannot be
  carried into another column (above), or a counter op leaves its type's
  range over the stale value. Core accepted the
  write over its own image, so this is the local image's staleness, not a
  reason to fail the fate (which would wedge fate ingest).

In both cases the write shows locally once Core's post-image for the row
arrives. Only Core, which mints seqs in order and refuses such writes before
minting one, treats either case as an error. The pending local overlay is not
merged and always wins locally.

A base seq names Core's image at that seq. When the originator's image at
`S` is its own prediction of Core's post-image (its write's fate arrived
before Core's image did), a value Core accepted before `S` that the
originator had not yet received still counts as seen: a write over that
image is not maybe conflicting although its writer never saw that value.
Naming the seq of the newest image Core itself delivered would make the
derivation exact; it is listed under Open Questions.

**Durable layout.** History, global-current and ahead-current records carry
no stamp fields. A history record carries, after
`authored_columns` and `counter_signs` (§4.3):

- `seq` (`U64`) — the write's seq; `0` on a pending record (below);
- `base_seq` (nullable `U64`) — the base's settled seq;
- `base_pending` (nullable record `{time: U64, node: UUID}`, which costs a null byte and an offset when null) — the base's pending
  predecessor.

History is keyed `(branch_key, row_uuid, seq, tx_time, tx_node_id)`: "the row
at seq `S`" is one prefix read, and "the row's writes after `S`" is one range
read. Pending writes (a node's own uploads, and foreign writes a relay holds
before their fate) are held in the same table with the same record layout and
`seq = 0`, so they sort before every accepted write of the row and never fall
in a range after a base seq. An accepted fate moves each of the transaction's
records from its `seq = 0` key to its key at the transaction's seq in the batch
that stores the fate; a rejected fate deletes them (SPEC 2 §2.7.1).

**Wire layout.** The wire `VersionRecord` carries, after `authored_columns`,
the version's `base` (`{ seq: Option<GlobalTime>, pending: Option<TxId> }`),
then `counter_signs` (§4.3). An upload carries its write's base. A history
record a peer receives carries the base Core stored; its seq is the
transaction's accepted `GlobalTime`, which travels with the bundle and is not
repeated per record. The byte receipt is the protocol test of the
`VersionRecord` postcard layout.

**Per-row cost.** A history record costs its `seq` (8 bytes) and its two
nullable base fields over the former stamp-free layout, and nothing on
current rows.

### 4.7 Refs: local work over origin

Every row image a node holds has a coordinate `(table, branch_key,
row_uuid)` (SPEC 11) and a **ref**, which says where the image comes from:

- **origin** (`Remote(Origin)`): Core's settled state as this node last
  received it. Core is the only remote and the only one that mints seqs.
- **local** (`Local`): this node's working state, which is origin plus every
  pending write the node holds (its own, and those it relays) that origin has
  not fated yet.

This is git with one remote. Origin is `origin/main`, the local ref is the
local branch with unpushed commits, and uploading is a push. Core accepting a
write is a rebase onto origin with per-cell auto-resolve (§4.6). A **maybe
conflicting** write (`INV-HIST-21`) is one Core rebased rather than
fast-forwarded: another writer's write landed between what its writer saw and
the write. Settling moves a write from the local ref into origin.

Storage is delta-encoded and does not name refs. Origin is
`jazz_physical_{id}_global_current`, stored in full. Local is origin plus
the sparse delta `jazz_physical_{id}_ahead_current`, which holds the newest
pending image of each row, already folded over origin's image. Nothing else
is stored per ref: no copy of the origin images the delta overrides (the
`ahead_shadow` table that held them is retired; the read masks origin by the
delta's presence instead). The tier of a read picks its refs
(`INV-REF-2`): `Global` reads `[origin]`, and `Local` and `None` read
`[local delta, origin]`.

**The stack rule.** A read is a stack of layers, top first, and the top
layer holding a row supplies it, whatever its stamp (`INV-REF-1`). Every
layer masks the rows of the layers below it before any predicate or
relational operator runs. Content and the deletion register are stacked
separately by the same rule (`INV-BVIEW-9`, `INV-BVIEW-10`). The stacks are:

```text
plain current read        [local, origin]
branch view, live base    [head@local, head@origin, base@local, base@origin]
branch view, frozen base  [head@local, head@origin, snapshot of base]
```

**Masks.** A layer narrowed by the read's access path must hide lower rows
by a relation that stays exact under that narrowing (`INV-REF-3`):

- _Own rows._ The layer's own row ids. Exact when the layer is whole, or
  when one row-closed path (a row-id prefix) bounds every layer of the stack.
- _Presence._ The layer's row ids, read without the index, so an edit that
  left the predicate still hides the row below. Only the layer's rows that
  share a lower candidate's id can hide one, and ids no candidate holds hide
  nothing, so the presence may be read whole or just for those ids, and it
  is read whichever way is bounded by the smaller side:
  - Under an index the local delta masks origin by its presence read
    whichever way reads fewer rows (a pending edit that moved a row out of
    the prefix still hides its origin image either way). Read whole, it
    costs the delta's pending rows; looked up by origin's candidates under
    the prefix, one probe each. A synced node holds few pending rows and
    many candidates (read whole); a local-only node, a long-offline one or
    a draft branch that exists only on this node holds a delta that is the
    whole table and few or no candidates (looked up). The node knows the
    pending count per table and branch key in memory, summed over the
    read's branch keys (pending rows on another branch are not read whole),
    and counts the candidates from origin's index keys under the prefix
    (an upper bound: tombstoned rows' entries and rows a further predicate
    drops still count), stopping at the pending count, so choosing never
    reads more than the cheaper mask does.
  - A branch view masks its base by the head's presence read by the base
    candidates' row ids: a keyed lookup of the head's refs
    ([#4005](https://github.com/garden-co/jazz/issues/4005)). A head can be
    as large as its base, so this costs the base candidates, not the head.

  Both are exact whatever the layers' sizes later become, so a live read
  stays correct as the delta grows and shrinks; the choice only moves cost.
  Inside a recursive step every presence is the masking layer's rows read
  whole (see below).

Under an index prefix each content layer of a branch view therefore reads
only that prefix, and the base's content costs its index matches. The
deletion registers are read by row id, not whole: every layer of both
branches is a keyed lookup by the row ids of the content candidates of
either branch. A head row inside the prefix can still be deleted by its base
image anywhere in the base key, and that image has the head row's id. Every
reader of a register reads it only for a content row's id, and stacking is
per row id, so narrowing each layer to the candidates' ids before stacking is
exact (`INV-BVIEW-10`). A lookup stays live: a key entering or leaving the
candidates, and any write to a looked-up row, updates it. A row-id read
bounds every layer by its row-id prefix instead.

A lookup cannot run inside a recursive step: Groove evaluates the step
without storage reads. Only a trusted include-deleted read hands an index
path to a step's source; there every presence and every deletion-register
layer is read whole, as without the lookup. That is exact (ids no candidate
holds hide or delete nothing); a presence costs its masking layer, and a
branch view's deletion registers cost the branches' rows outside the prefix.

**Peers (out of scope).** A peer remote would be one more sparse delta, read
as `[local, peer, origin]`. Merging all peers into one delta keeps the stack
short, as a relay's overlay already does. The model leaves room for it,
because no stored or sent byte encodes "a pending predecessor is the
writer's own node" (`INV-REF-4`): a base names an unsettled commit by its
writer's id (only the sender's own may go by how far back it is), and
pending history is keyed by writer. Peers would need:

- per-transaction signatures, so Core can accept a write forwarded by a node
  that did not author it (SPEC 7 is not an end-to-end signature protocol);
- grant-based sharing of pending rows, since a peer cannot evaluate read
  policy authoritatively;
- relaxing `INV-HIST-20` to wait for a foreign predecessor Core has not received;
- push forwarding the predecessors a write contains ahead of it on the
  pusher's Core link, so link order still puts the predecessor first.

[#4006](https://github.com/garden-co/jazz/issues/4006) tracks this design.

### 4.8 Subsumed merge-strategy backlog

The former TODO notes on complex merge strategies are treated as future surface
area over this chapter's deterministic merge contract. Built-in strategies cover
the first engine paths; richer set/map/rich-text/custom strategies must still
produce deterministic, grouping-insensitive merge results and must fail closed
without wedging authority progress.

### 4.9 History retention

A table keeps full history by default: every accepted version stays in its
history, for history reads (`history.<table>`), serializable snapshots,
snapshot references and branch views. Who may read a table's history is
its history rule's to say (ch. 7.6). A table whose rows are overwritten
often and whose past is worthless, such as editor presence, can declare
**latest-only** retention instead (`table.history("latest")`, a public
`TableSchema` with `history: "latest"`).

Retention is a property of what nodes keep, not of how rows are stored. A
retention change is a schema version of its own (ch. 2 §2.4) that keeps its
predecessor's stored names; it deploys without a migration, joined by an
empty lens like an index-only change. Several versions can be live at
once (sessions pinned to different bundles), so retention is decided per
write: a write prunes by the version it was written under. At the
authority that is the version its session declared, else its bundle's
write version; a node's own writes, and the versions a replica receives,
go by its own schema. A relay forwards its sessions' commits over its own
link, so the authority prunes them by the relay link's version, not each
writer's (a known limit: a relay serves one deployment's schema). A write under a version that declares a table
latest-only prunes that row's older versions; a write under one that
keeps it in full prunes nothing, so rolling a deployment back to a
full-history bundle stops the pruning for the sessions on it.

What a store refuses goes by every version it admitted instead: once any
of them declares a table latest-only, some of its history may be gone,
so the table's history reads stay refused and its writes stay blind
(below), also after a rollback. What was pruned stays pruned (a known
limit).

Turning latest-only on loses the history a row had, at that row's next
write under it, and cannot be undone, so a deploy that makes a table
latest-only for the first time (some admitted version, counting the
schema a server was started with, keeps it in full and none latest-only
yet) is refused (`drops_history`, naming the
tables) unless it confirms with `allowDroppingHistory: true` (a
`createJazz` option, also in the deploy API). Publishing another
latest-only version of it later, or rolling back and forth, needs no
confirmation. Tables are matched by name, so a table renamed in the same
deploy is not caught, and a row that already holds a chunked value keeps
it but refuses the next one written to it (`INV-HIST-25`).

A latest-only node keeps each row's current version, the newest accepted
version it superseded, and the versions above that: its own unsettled
writes, or a relay's. Write checks, keyed fanout and a replica's settled
reads under its pending writes read that one superseded version; every
older accepted version is dropped as the node writes or receives the
next (`INV-HIST-26`). A client whose own schema keeps the table in full
keeps full history locally. Rows are
still deleted by tombstones, which a replica needs to drop a copy no read
covers (`INV-SYNC-17`). A delete authors no cells, so its tombstone holds
the row as the version it superseded held it, and once the tombstone is
accepted the node keeps no superseded version of the row: keyed fanout
reads the row's keys from the tombstone, a restore writes over the
tombstone, and no other write is built over a deleted row. Deleting a
latest-only row therefore stores no more than keeping it. A tombstone
whose commit also wrote the row (an update and a delete in one
transaction, or an edit merged over a delete) holds other cells, so the
version it superseded stays for keyed fanout, as for any write. The
authority prunes once the commit has passed its checks, which read the
superseded versions. A replica's own
delete keeps the settled version under it while it is pending, since a
refusal brings it back. The tombstone keeps the row's cells: a restore
without values and `includeDeleted` reads use them.

What reads past versions cannot work on a latest-only table:

- branch views read their frozen bases from history, so `branchBy` is
  refused when the schema compiles;
- a text-merging column merges a write with the version its writer saw
  (`INV-HIST-24`), so it is refused when the schema compiles;
- a value large enough to be chunked (over the inline threshold, ch. 3)
  is refused when written: its deltas and access proofs name a base
  version the authority may already have dropped (`INV-HIST-26`);
- `history.<table>` reads, serializable transactions, snapshot references
  and reads at an explicit seq fail with a typed not-supported error
  (`INV-HIST-27`);
- a write is never maybe conflicting: the versions its writer missed are
  gone, so §4.6's conflict analysis has nothing to compare. Plain columns
  still apply per cell in arrival order (`INV-HIST-8`) and counters still
  sum (`INV-HIST-10`).

The authority also drops the dedupe entry (`_jazz_transactions`) of an
accepted commit that wrote only tables its version declares latest-only
(by the rule above) once the same node's
next commit is accepted, so it keeps one such entry per node: the newest,
which holds the node's counter and answers the resend most likely to come.
A resend of a commit whose entry is gone is answered as accepted, with its
rows as they are now, rather than applied again, when its tx is at or
below the newest one whose entry the store dropped for that node: a
node's commits arrive in order (`INV-HIST-23`), so it came first. Across
shards they do not: a cross-shard part the shard still holds or fixed a
position for is applied even below that tx, and a part's entry is never
dropped, since it records its cross-shard commit's fate. A replica that
loses the tail of its file numbers its next commits past its clock
(`INV-EDGE-28`), above every dropped one; only a clock moved back past
dropped commits could have a new commit taken for a resend, as a reused
id would be under exact dedupe (a known limit: that latest-only row's
next write overwrites what was lost). A rejected commit's entry is
never dropped, and a later write built on a dropped commit counts as blind
(`INV-HIST-28`).

A subscription that resumes over a latest-only input that changed since it
settled reopens fresh rather than reading its prior result through history
(`INV-HIST-27`).

A replica reads each live result as of its read's settled position while
it holds others' newer versions (ch. 8 §8.4), a cut a latest-only table
cannot serve: it reads such a table as it holds it, as a branch view does
(a known limit, `INV-HIST-29`).

### Purged deletions

A deleted row keeps its tombstone and its history images for good, so
deleting a row stores more than keeping it (in a latest-only table, the
tombstone alone, §4.9). One table is different:
superseded space-key deliveries (`__e2ee_space_deliveries`), which E2EE
compaction deletes as a space rotates (E2EE protocol R1). There the
authority removes a deleted row whole, its tombstone, every history image
and their index entries, once the delete is older than a horizon
(`INV-HIST-34`). Rows of a system table are never updated or restored, so
a deleted delivery's position is its delete's, and commit positions are
the authority's hybrid-clock time (SPEC 15 §15.3): the position of the
store's clock less the horizon bounds what may go. The purge pass runs
in each tick after the sync tick, which fanned out every delete accepted
so far, so a session watching a row is sent its deleted image before the
row goes: that order is the guarantee. A row's `$updatedAt` plays no part: a writer may
set it.

The horizon is a server setting, `JAZZ_PURGE_HORIZON_MS` (30 days by
default; `DbConfig::purge_horizon_ms`). The authority purges in bounded
passes each tick, walking the table's `_clock` index from where it last
stopped, so a pass costs the rows written to that table since the last
one. Replicas and relays never purge: a device keeps tombstones only for
rows it once held.

What was purged is stored per table in `_jazz_purged_v1` (encoding
version 1: the stored table name, the position walked through, and the
newest delete position purged), created by the first pass that walks a
row. A store without it purged nothing. Reads that need a purged row are
answered another way (`INV-HIST-35`):

- a read resuming from a `since` below the newest purged delete opens
  fresh (ch. 8 §8.11): no version after `since` records the delete, so a
  resume would leave the replica's live copy in place;
- a read at a cut below it fails: in a serializable transaction with a
  conflict, so a retry reads a newer snapshot, and otherwise (a snapshot
  reference, an explicit seq) with a query error, never the retryable
  snapshot-unavailable one, since the purged rows never come back;
- a history read of the table fails with a typed not-supported error.

A serializable commit needs no rule of its own: the authority validates
its reads against current state (ch. 3 §3.7), where a purged row was
already deleted. A delete of a purged row is refused as for a row that
never existed, and an insert reusing its id is a new row that the
table's insert policy decides.

Compatibility: an older build that opens a purged store purges no
further, and may resume a replica's read across a purge, leaving it a
cold live copy of a delivery the server deleted. That row was really
delivered, and every E2EE decision reads only the current key version's
deliveries, which compaction never deletes, so the copy is inert.

### 4.10 History truncation

An app's backend can truncate the history of specific rows
(`jazz.truncateHistory(table, ids)`, an admin operation of the authority;
`Db::truncate_history` in Core). It is meant for retention limits and
redaction: an ordinary update blanks the columns to scrub, optionally a soft
delete hides the row, and the truncation then deletes the versions that
still hold the old values. A soft delete alone keeps the cells (§4.4), so
the update is what removes them from the current version.

For each listed row, on every branch, the authority keeps the current
version (live or deleted) and deletes every accepted version it superseded,
including the newest one, which latest-only pruning keeps (§4.9), and the
as-sent copies text merges keep of their writers' values (§4.3), which hold
old values too. Chunks referenced only by the deleted versions are
reclaimed by their refcounts (ch. 19). Dedupe entries stay, so a resend of
an accepted commit is still answered rather than applied again
(`INV-HIST-30`). One call truncates every listed row in one transaction,
as one commit of any size is (ch. 3).

A truncation is refused with a retryable error while a cross-shard commit
holds one of the rows (ch. 15), or while a row has changes the authority
has not yet fanned out to its sessions, since that fanout reads the version
the change superseded. It is refused outright for:

- a table with `branchBy`: a branch view over a frozen base reads the base's
  row as it was at the cut from history (ch. 11 §11.3), so the view would
  lose the row, as latest-only tables refuse `branchBy` for (§4.9);
- a table with an encrypted text-merging column: its current cells may
  derive from merge inputs kept in history (E2EE protocol §5.7);
- system tables.

Schema versions share stored tables (ch. 10), so the first two apply when
any admitted version that shares the table declares them, whichever version
the call names it by. The backend states its schema version's hash with
the request, and `table` is looked up in that version's names; a table it
does not have, or a request that states no version, is looked up in the
schema the store opened with. A version the authority never admitted is
refused. Erasure (§4.11) finds its table the same way.

A truncation is a write of the authority's own. Each truncated row gets a
new version at a fresh position: it keeps the row's cells and deletion
state, authors no column (state `NO_CONTENT`), and carries the state bit
`HISTORY_DROPPED`. Every later version of the row keeps that bit, so the
row's current version tells whether its history was ever truncated, and
the version the truncation superseded stays as the base later writes
merge over. The new version syncs like any other: replicas holding the
row in a result receive it. Repeating a truncation before another write leaves
the existing truncation in place. Opening a beta.8 store drops its
`_jazz_row_history` table and the truncation markers it held.

What reads or builds on the removed versions:

- **Reads at a past cut** (snapshot references, explicit positions,
  `history.<table>`) before the truncation answer from what the row still
  holds: the kept version where it is at or before the cut, otherwise the
  row is absent. This bends `INV-TIME-4` (ch. 11 §11.1): see there.
- **A text merge or chunked edit built on a removed version** (of a row
  marked `HISTORY_DROPPED`) has no base to merge or apply over; merging
  over none would overwrite every edit since its base (`INV-HIST-24`). It is refused with reason
  `base_truncated` (`INV-HIST-31`). That holds also when the write's own
  base is an earlier write of its writer accepted since, while the chain
  of its writer's writes starts at a removed version (the merge falls back
  on that one). A link of the chain accepted before the truncation, whose
  as-sent copy is gone, superseded that first version, so the same check
  covers it. The refusal takes its commit with it, as every refusal does
  (`INV-HIST-20`).
- **Any other write built on a removed version** (plain columns, counters)
  applies per cell in arrival order, as on a latest-only table (§4.9).
- **Serializable transactions** that read the row before the truncation
  conflict, as across any write of the row.
- **A subscription resuming** from before a truncation cannot read its
  prior result back where it held a removed version, but needs no special
  case: the resumed read's held rows replace the replica's (ch. 8 §8.6),
  and a cached row they no longer hold is asked for whole, so a row that
  left the result while the replica was away leaves it on resume.

Replicas keep the history they already received. Live readers are not told
to drop it yet, and a replica that never resumes keeps its copy, so a
truncation removes data from the authority, not from every device. Removed
data can remain in the database file until the database reuses the space.

### 4.11 Row erasure

An app's backend can erase specific rows (`jazz.eraseRows(table, ids)`, an
admin operation of the authority; `Db::erase_rows` in Core). It is meant
for erasure requests such as GDPR's: unlike a truncation (§4.10), which
keeps the current version, an erasure keeps nothing of the row's content.

For each listed row, on every branch, the authority deletes every version
it keeps (current, superseded and as-sent) and writes one tombstone at a
fresh position: deleted and without content (`DELETED | NO_CONTENT`),
every stored cell NULL, and marked `PURGED` (`INV-HIST-32`). The
encrypted text-merge rows of the row (its marks, copies and resolutions
in `__e2ee_merge_resolutions`, E2EE §5.7) hold its ciphertext, and are
erased the same way. Chunks referenced only by the deleted versions are
reclaimed by their refcounts (ch. 19). An id the table never held, or an
already erased row, is skipped. All listed rows go in one transaction.
Dedupe entries stay, so a resend of an accepted commit is still answered
rather than applied again.

The tombstone is what keeps the row erased: every later write of its id
is refused with `row_erased` (`INV-HIST-33`), whether an update, a delete,
a restore or an insert that reuses the id, from the authority's own
backend or from a replica that wrote while offline. The refusal takes the
writer's commit with it, as every refusal does (`INV-HIST-20`). A session
that may not read the row is answered as for a row Core does not hold, so
the refusal tells it nothing.

An erasure is refused, as a truncation is, while a cross-shard commit
holds one of the rows or a row has changes not yet fanned out, and
outright for a table any admitted version gives `branchBy` (a branch view's
frozen base reads the row from history) and for system tables.

What reads the erased row:

- **Current reads and subscriptions** lose it, as for a delete: the
  tombstone syncs like any write, and a subscription resuming from before
  the erasure drops the row (ch. 8 §8.6). Unlike a deleted row, it is not
  among the rows a read with `includeDeleted` lists either.
- **Reads at a past cut** (`history.<table>`, snapshot references) omit
  it (ch. 11 §11.1).
- **Serializable transactions** that read the row before its erasure
  conflict. One that lists it at its tombstone does not conflict over it:
  older replicas list erased rows among the deleted ones.

Replicas that held the row keep the versions they received until they
learn of the erasure. A device that already synced the row's ordinary
deletion can keep its copy. Removed data can remain in the database file
until the database reuses the space. Backups taken before the erasure still
hold the row.

## Open Questions

- 🔶 [#1782](https://github.com/garden-co/jazz/issues/1782) — External merge strategies and schema-version movement.
- A base seq that names the originator's own prediction of Core's post-image
  (§4.6) is taken as Core's image at that seq, so the maybe-conflicting
  derivation can miss a value Core accepted before it that the originator
  had not received. An exact derivation needs the originator to name the
  newest seq whose image Core delivered, with its own writes accepted after
  it as the pending chain (no tracking issue filed yet).
