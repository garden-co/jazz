# Jazz fixtures

Pinned byte payloads shared by the Rust and TypeScript tests. Each is
independent of any binding runtime; regenerate one only together with the
code that defines its format.

- `../layers/db/fixtures/binding_codec_golden.json`: the binding row-batch
  codec (`jazz-db` `binding_codec.rs`, `binding-codec-golden.test.ts`). It
  lives in jazz-db, which embeds it, so the published crate contains it.
- `../layers/db/fixtures/link_wire_failure_v1.json`: how the upstream link
  classifies a server's `WireError` (`jazz-db` `link.rs`
  `LinkFailure::from_wire_error`, `thin/link-failure.test.ts`). Not bytes but
  a rule table: the thin client cannot call Rust, so it is held to this.
- `native_query_codec.json`, `native_row_codec.json`: the TypeScript native
  query and row codecs.
- `cursor_query_v1.json` pins the shared `jazz.query.v1` encoding for bindings,
  thin clients, and replica sync. Its prefix is `02 ff 51 01`: a Postcard
  byte string containing `ff 51`, followed by version 1. The v0 fields follow,
  including the ordinary optional limit, then a length-prefixed extension block.
  Each extension is a Postcard unsigned 32-bit tag and a length-prefixed byte
  string, in strictly increasing positive tag order. Readers reject unknown tags.
  Tag 1 carries the cursor position as a Postcard map of column names to typed
  values, including the ID and any branch columns. It may appear once.
  The position is part of the query shape identity, like the offset.
  Ordinary queries still use the v0 bytes. New readers accept both layouts,
  including inside other messages. Old readers reject the v1 marker as an
  invalid UTF-8 table name. Upgrade serving replicas before using cursors.
  Query shape identity is independent of this framing.
- `current_version_v1.json`: what `jazz-tools generate` ships for an app's
  current version (`jazz-db` `current.rs`, `format` 1), by which a fresh
  in-memory store opens without the app's earlier versions. A reader ignores
  another `format` and opens along the migrations instead.
- `relation_query_postcard.json`: relation IR postcard bytes
  (`jazz-model` `relation_codec.rs`, `ir.test.ts`).
- `relation_shape_id_preimage.json`: canonical shape-identity preimages
  (`jazz-query-v0` plus a retained relation's `jazz-relation-v1` tree) and the
  resulting shape ids. Receivers recompute shape ids on registration, so these
  bytes are a cross-release contract.
- `union_arm_label_v2.json`: derived labels of unnamed union arms
  (`jazz.union-arm-label.v2`, `jazz-model` `union_arm_label.rs`): preimages,
  labels, and a nested union filled innermost first.
- `result-key.json`: result-key sidecar addresses (`jazz-types` `object.rs`).
- `snapshot_ref_v1.json`: snapshot reference codec.
- `../../jazz-text/fixtures/text_merge_vectors_v1.json`: the text merge
  conformance corpus of merge-function version 1 (`jazz-text-conformance`),
  frozen: a change to any result is a new `MERGE_FN`.
- `sqlite_sync_wire_v1.json`: the sync wire corpus (`sync_wire_corpus.rs`,
  `wire-frame-artifact-corpus.test.ts`).
- `thin_wire_v1.json`: thin client request and response frames (`jazz-protocol`
  `thin.rs`, `thin/wire.test.ts`).
- `websocket_prelude_v1.json`: WebSocket v1 admission preludes (the one JSON
  message before binary wire frames).
- `wire_hello_frames_v6.json` and
  `../layers/protocol/fixtures/wire_frame_artifact_corpus_v6.json` (in
  jazz-protocol, which embeds it): the wire v6 frame corpora.
- `sqlite-storage-v1/`: stores written by storage format 1 (see its README).
- `pre-sqlite/`: stores from before storage format 1, which must be refused
  (see its README).
