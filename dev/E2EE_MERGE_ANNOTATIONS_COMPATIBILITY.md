# Merge annotations in private state: encoding and compatibility

Status: new with encrypted text merges, step 7 (behind the `e2ee-text-merge`
gate). Nothing is migrated: no store holds this document before it.

## 1. What is stored

| Encoding                         | Where it lives                                                                                                                       | Change |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ | ------ |
| `jazz-e2ee-merge-annotations-v1` | The device's private store, document `merge-annotations` of the account scope, as the platform's protected blob (E2EE protocol §6.1) | New    |

Nothing reaches the shared store, history or the sync wire: the annotations
are those the upstream sent in `MergeRows` (SPEC 8 §8.4.1), whose wire
encoding is unchanged.

## 2. The layout

All integers unsigned big-endian; strings UTF-8 with a four-byte length.

```text
magic "JE2A" (4a 45 32 41), version 01
count                                   u32
per annotation:
  table (stored name)                   u32 length + bytes
  row id                                16 bytes
  branch key                            u32 length + bytes
  image seq                             u64
  column (stored name)                  u32 length + bytes
  origin tag                            u8: 00 unmarked, 01 stored,
                                            02 pending, 03 resolved, 04 unknown
  for 01–03: branch key, seq            u32 length + bytes, u64
```

Pinned byte for byte by `merges::tests::the_annotations_document_has_its_pinned_encoding`
in `crates/jazz-e2ee-client/src/merges.rs`; any other bytes (another magic or
version, an unknown tag, trailing bytes, a short read) do not decode.

## 3. Compatibility

- **Older runtimes** never read the document: they list and load `held-*` and
  `floor-*` documents only, and a bulk scope read hands them a document they
  ignore by name.
- **A later layout** gets a new version byte and name
  (`jazz-e2ee-merge-annotations-v2`). A runtime that finds a version it does
  not read skips the document, reports it (`skipped-record`), and asks its
  upstream for the rows' annotations again (the refetch fallback): losing the
  document costs only those requests, never a wrong value, because a cell with
  merge rows and no annotation reads `merge-pending` until it is told.
- **Bounds.** At most 65,536 annotations, the newest kept; `Unknown` origins
  are never kept.
- **Wipes.** The document belongs to the account scope and goes with it
  (E2EE protocol §6.4).
