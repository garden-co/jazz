# Jazz invariant registry

This is the human entry point for the out-of-band Jazz invariant registry.
Numbered specification chapters remain normative; these records connect their
stable `INV-<AREA>-<n>` anchors to implementation and test receipts.

The authoritative records live in the one repository-wide
[`crates/invariant-registry.jsonl`](../../invariant-registry.jsonl) file: one
canonical JSON object per physical line, sorted by invariant ID then domain.
Filter Jazz records with `rg '"domain":"jazz"' crates/invariant-registry.jsonl`,
or find one directly with `rg '"id":"INV-API-1"' crates/invariant-registry.jsonl`.

`dev/gates/invariant-registry.sh` validates the record shape, stable IDs,
duplicate domain/IDs, cited Rust/TypeScript tests, and covered-without-test
mistakes. The JSONL itself is the complete invariant data source; it carries
no migration shadow registry or historical receipt.
It reports `now` + `untested` as visible documented debt without failing.
Every record is in the `jazz` domain.

`Status` is a closed planning vocabulary validated by the gate. `Coverage` is
deliberately free-form human receipt text, not an enum: only `✓` has a machine
meaning (it requires a cited existing test). Implementation anchors are
human-maintained pointers and are not mechanically validated because the
existing corpus intentionally permits abbreviated files, multi-symbol anchors,
and planned implementations; test citations are the validated contract.

## Areas outside the numbered chapters

`INV-E2EE-MERGE-1` to `INV-E2EE-MERGE-6` (text merges on encrypted columns)
are stated in [E2EE protocol](E2EE_PROTOCOL.md) §5.7, the first invariants of
the E2EE companions. They are `target` until encrypted text columns are
built.

## Reserved ids

Some ids and ranges were allocated during drafting but are not cited by any
Jazz chapter and therefore have no record yet. A record is created only when a
chapter cites the invariant; this avoids treating deliberate numbering gaps as
dangling references.

The IDs `INV-SYNC-18` and `INV-SYNC-22` are retired with server-edge admission.
They must not be reused for unrelated behavior.

The removed server-edge acceptance and topology contracts `INV-EDGE-8` and
`INV-EDGE-12` are retired; their identifiers must not be reused. Core now
authorizes every ordinary client write as specified in chapter 9.

Retired with the version DAG when linear Core-sequenced history replaced it:
`INV-HIST-5` (Core mints merge versions over concurrent heads), `INV-HIST-7`
(a merge version's time follows its heads), `INV-HIST-16` (divergent merge
versions re-fold their raw head sets) and `INV-HIST-19` (the durable
merge-head helper). Their IDs must not be reused. Core now merges every
accepted write into the row's post-image as it sequences it, so there are no
merge heads, merge versions or merge-head rows; the surviving user-visible
guarantees are `INV-HIST-8`, `INV-HIST-10`, `INV-HIST-15` and `INV-EDGE-16`
(ch. 4 §4.3).

These ids must not be reused either: `INV-ARR-*`, `INV-INC-*`,
`INV-LARGE-*`, `INV-MV-*`, `INV-OK-*`, `INV-REC-*`, `INV-SHAPE-*`,
`INV-STORAGE-*`, `INV-TICK-*`, and every `INV-QUERY` id below `INV-QUERY-39`
that has no record. Their
guarantees are covered by `INV-QUERY-39` (recursive set semantics; was
`INV-REC-3`, `INV-REC-6`, `INV-REC-17`), `INV-QUERY-40` (one-shot reads; was
`INV-OK-3`, `INV-TICK-19`), `INV-QUERY-41` (result-only deliveries; was
`INV-TICK-3`, `INV-QUERY-28`), `INV-PERF-9` (incremental cost; was
`INV-INC-1`, `INV-INC-2`), `INV-CONTENT-1` (large values), `INV-LOWER-13`
(ordering) and `INV-LENS-23` (storage format).

## Open Questions

None.

Retired with removal of server-edge admission: `INV-EDGE-4`, `INV-EDGE-5`,
`INV-EDGE-9`, `INV-EDGE-10`, `INV-EDGE-17`, and `INV-EDGE-18`. Their IDs must
not be reused. Core authorizes writes directly; there are no edge permission
subscriptions, stale-scope acceptance, or deferred edge-fate gates.
