//! A replica that skipped a catalogue version it could not read stored that
//! version's rows without the columns it did not know. Once it can read the
//! version, those rows read as the authority holds them (SPEC 8.10).

use std::collections::BTreeMap;
use std::path::Path;

use jazz::db::{
    CatalogueSchema, CatalogueUpdate, Db, DbConfig, DbIdentity, FileOptions, FrameJoiner,
    InsertOptions, ReadOpts, ReadSpan, ReadTier, SyncCell, SyncMessage, Transport, TransportError,
    block_on, encode_frames,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{LensOp, MigrationLens, TableLens};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

use crate::common::{allow_all_policies, compile_schema};

fn v1() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

/// `v1` plus a column whose type an older build lacks (see `OlderBuild`).
fn v2() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .nullable_column("shape", ColumnType::Bytea)
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

fn add_shape() -> MigrationLens {
    MigrationLens::new(
        v1().version_id(),
        v2().version_id(),
        vec![TableLens {
            source_table: "notes".into(),
            target_table: "notes".into(),
            ops: vec![LensOp::AddColumn {
                column: "shape".into(),
                default: Value::Nullable(None),
            }],
        }],
    )
    .unwrap()
}

fn config(node: u8, schema: JazzSchema) -> DbConfig {
    DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )
}

fn deployed_at_v2(node: u8) -> DbConfig {
    config(node, v2()).with_migrations(vec![v1()], vec![add_shape()])
}

/// The link of a build without `v2`'s column type: that version decodes as
/// unsupported, every message passed through the real wire encoding.
struct OlderBuild {
    inner: Box<dyn Transport>,
}

impl Transport for OlderBuild {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        let mut message = self.inner.try_recv()?;
        if let SyncMessage::Catalogue(CatalogueUpdate { versions, .. })
        | SyncMessage::Welcome {
            catalogue: CatalogueUpdate { versions, .. },
            ..
        } = &mut message
        {
            for version in versions {
                let CatalogueSchema::Known(known) = &version.schema else {
                    continue;
                };
                let json = serde_json::to_string(known.schema.public_schema()).unwrap();
                if !json.contains(r#"{"type":"Bytea"}"#) {
                    continue;
                }
                version.schema = CatalogueSchema::Unsupported {
                    id: known.id,
                    json: json
                        .replace(r#"{"type":"Bytea"}"#, r#"{"type":"Hologram"}"#)
                        .into_bytes(),
                    error: String::new(),
                };
            }
        }
        let mut joiner = FrameJoiner::default();
        encode_frames(message)
            .unwrap()
            .iter()
            .find_map(|frame| joiner.push(frame).unwrap())
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        self.inner.features()
    }
}

/// Until a type newer than v2.0.0-beta.0 exists, `v2`'s stands in for one:
/// a replica with no record judges what it may have skipped by that.
fn beta0_lacks_the_type() {
    jazz::db::set_beta0_lacks_for_test(Some("Bytea"));
}

/// An authority at `v2` holding one note with a shape.
fn authority() -> Db {
    beta0_lacks_the_type();
    let server = block_on(Db::open(deployed_at_v2(0))).unwrap();
    block_on(server.set_authority()).unwrap();
    block_on(server.insert(
        "notes",
        BTreeMap::from([
            ("title".to_owned(), Value::String("first".into())),
            (
                "shape".to_owned(),
                Value::Nullable(Some(Box::new(Value::Bytes(vec![7; 8])))),
            ),
        ]),
        InsertOptions {
            row_id: Some(RowUuid::from_bytes([1; 16])),
            ..Default::default()
        },
    ))
    .unwrap();
    server
}

fn open_at(path: &Path, config: DbConfig) -> Db {
    block_on(Db::open_at(config, path, FileOptions::default())).unwrap()
}

type Cells = Vec<Vec<(String, Option<Value>)>>;

fn notes(db: &Db) -> Cells {
    let all = db.prepare_query(&Query::from("notes")).unwrap();
    block_on(db.all(&all, ReadOpts::default()))
        .unwrap()
        .iter()
        .map(|row| {
            row.cells()
                .map(|(column, value)| (column.to_owned(), value.cloned()))
                .collect()
        })
        .collect()
}

/// `replica` subscribes to every note through `upstream` (which itself
/// follows `behind`, if given) until it is quiet, and returns what it reads.
fn synced(replica: &Db, upstream: &Db, behind: Option<&Db>, older: bool) -> Cells {
    let (up, down) = jazz::db::duplex();
    let up: Box<dyn Transport> = if older {
        Box::new(OlderBuild { inner: up })
    } else {
        up
    };
    let link = block_on(replica.connect_upstream(up));
    let session = block_on(upstream.accept_subscriber(down, AuthorSubject::SYSTEM)).unwrap();
    let all = replica.prepare_query(&Query::from("notes")).unwrap();
    let sub = block_on(replica.subscribe(&all, ReadOpts::default())).unwrap();
    for _ in 0..16 {
        block_on(replica.tick()).unwrap();
        block_on(upstream.tick()).unwrap();
        if let Some(behind) = behind {
            block_on(behind.tick()).unwrap();
        }
    }
    assert!(replica.upstream_refusal(&link).is_none());
    let read = notes(replica);
    drop(sub);
    replica.detach_connection(&link);
    let _ = session;
    read
}

/// Leaves at `path` what a build at `v1` without `v2`'s type stores after
/// syncing the authority's note: the title, at the version the authority
/// holds. This build records the cell it strips; a release before it
/// (`released`) records nothing and keeps no mark.
fn synced_without_the_type(path: &Path, server: &Db, released: bool) {
    jazz::db::set_older_build_for_test(released);
    let bob = open_at(path, config(1, v1()));
    let read = synced(&bob, server, None, true);
    drop(bob);
    jazz::db::set_older_build_for_test(false);
    assert_eq!(read.len(), 1, "the row reached the store");
}

fn synced_by_an_older_build(path: &Path, server: &Db) {
    synced_without_the_type(path, server, true);
}

/// The cells recorded unknown in the store at `path`. White-box: what a read
/// of one answers is not decided yet (SPEC 8.10), so no public API shows it.
fn unknown_cells(path: &Path) -> i64 {
    let file = jazz::storage::Storage::open(path).unwrap();
    let recorded: i64 = block_on(file.query_row(
        "SELECT count(*) FROM sqlite_master WHERE name = '_jazz_unknown_cells_1'",
        [],
        |row| row.get(0),
    ))
    .unwrap();
    if recorded == 0 {
        return 0;
    }
    block_on(
        file.query_row("SELECT count(*) FROM _jazz_unknown_cells_1", [], |row| {
            row.get(0)
        }),
    )
    .unwrap()
}

/// A link that leaves out the peer's offer of `bits`: an upstream that
/// says nothing of them, as an older relay does.
struct Without {
    inner: Box<dyn Transport>,
    bits: u64,
}

impl Transport for Without {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inner.try_recv()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        self.inner.features() & !self.bits
    }
}

/// The control: bob never skipped `v2`, and reads what the authority holds.
#[test]
fn a_replica_that_skipped_nothing_reads_the_authoritys_cells() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority();
    let bob = open_at(&dir.path().join("bob.sqlite"), deployed_at_v2(1));
    assert_eq!(synced(&bob, &server, None, false), notes(&server));
}

/// Bob's app upgrades with Jazz, so his store admits `v2` before it syncs.
///
/// ```
/// server ──row{title, shape}──► bob (older build)  keeps title
/// bob ──reopens at v2──► syncs                     reads title, shape
/// ```
#[test]
fn an_app_upgraded_before_it_syncs_reads_the_cells_it_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let server = authority();
    synced_by_an_older_build(&path, &server);

    let bob = open_at(&path, deployed_at_v2(1));
    assert_eq!(synced(&bob, &server, None, false), notes(&server));
}

/// Bob upgrades Jazz and syncs, so his store learns `v2` from the
/// catalogue, and only then upgrades his app.
///
/// ```
/// server ──row{title, shape}──► bob (older build)  keeps title
/// bob ──reopens at v1──► syncs, learns v2
/// bob ──reopens at v2──► syncs                     reads title, shape
/// ```
#[test]
fn an_app_upgraded_after_it_syncs_reads_the_cells_it_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let server = authority();
    synced_by_an_older_build(&path, &server);

    let bob = open_at(&path, config(1, v1()));
    synced(&bob, &server, None, false);
    drop(bob);
    let bob = open_at(&path, deployed_at_v2(1));
    assert_eq!(synced(&bob, &server, None, false), notes(&server));
}

/// A relay upgrades Jazz only, and carol, new and at `v2`, syncs through it.
///
/// ```
/// server ──row{title, shape}──► relay (older build)  keeps title
/// server ◄──► relay (upgraded) ◄──► carol (v2)       reads title, shape
/// ```
#[test]
fn an_upgraded_relay_serves_the_cells_it_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("relay.sqlite");
    let server = authority();
    synced_by_an_older_build(&path, &server);

    let relay = open_at(&path, config(1, v1()));
    let (up, down) = jazz::db::duplex();
    let _link = block_on(relay.connect_upstream(up));
    block_on(server.accept_subscriber(down, AuthorSubject::SYSTEM)).unwrap();
    for _ in 0..16 {
        block_on(relay.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    let carol = block_on(Db::open(deployed_at_v2(2))).unwrap();
    assert_eq!(synced(&carol, &relay, Some(&server), false), notes(&server));
}

/// A relay that has not refetched the note's shape yet is asked for the
/// notes once. The answer ships once, so nothing would correct a missing
/// shape later: the relay refuses it, naming the table, and sends no row.
/// White-box: a peer on the wire, since a client's own one-shot read hides
/// which store answered it.
///
/// ```
/// server ──row{title, shape}──► relay (older build)  keeps title
/// relay (upgraded to v2, offline) ◄──one-shot read── carol
///                                 ──refused──►       no row
/// ```
#[test]
fn an_upgraded_offline_relay_refuses_a_one_shot_answer_missing_cells() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("relay.sqlite");
    let server = authority();
    synced_by_an_older_build(&path, &server);
    let relay = open_at(&path, deployed_at_v2(1));

    let (mut carol, down) = jazz::db::duplex();
    block_on(relay.accept_subscriber(down, AuthorSubject::SYSTEM)).unwrap();
    carol
        .send(SyncMessage::Read {
            id: 1,
            query: Box::new(Query::from("notes")),
            binding: BTreeMap::new(),
            include_deleted: false,
            tier: ReadTier::LocalFirst,
            wait: None,
            view: Box::new(jazz::protocol::ReadViewSourceSpec::Current),
            since: None,
            span: ReadSpan::Once {
                at: None,
                mode: None,
            },
        })
        .unwrap();
    let mut refused = Vec::new();
    for _ in 0..4 {
        block_on(relay.tick()).unwrap();
        while let Some(message) = carol.try_recv() {
            match message {
                SyncMessage::Refused { id, message, .. } => refused.push((id, message)),
                SyncMessage::Rows { images, .. } => assert!(images.is_empty(), "{images:?}"),
                _ => {}
            }
        }
    }
    let [(1, message)] = &refused[..] else {
        panic!("one refusal of the read, got {refused:?}");
    };
    assert!(message.contains("rows of \"notes\""), "{message}");
}

/// Offline after the upgrade, bob does not know the note's shape: whatever
/// his read answers, it is not that the shape is null.
///
/// ```
/// server ──row{title, shape}──► bob (older build)  keeps title
/// bob ──reopens at v2, offline──► reads            never shape = null
/// ```
#[test]
fn an_upgraded_offline_replica_does_not_read_a_skipped_cell_as_null() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let server = authority();
    synced_by_an_older_build(&path, &server);

    let bob = open_at(&path, deployed_at_v2(1));
    let all = bob.prepare_query(&Query::from("notes")).unwrap();
    for row in block_on(bob.all(&all, ReadOpts::default())).unwrap_or_default() {
        let shape = row.cell("shape");
        assert_ne!(
            shape,
            Some(Value::Nullable(None)),
            "a missing cell read as null"
        );
    }
}

/// `v1` plus a copy of `title` beside the column an older build lacks.
fn v2_copy() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .column("heading", ColumnType::Text)
                    .nullable_column("shape", ColumnType::Bytea)
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

/// A copy lens fills only rows from before its version: a row written under
/// the skipped version keeps the copy its writer gave it.
///
/// ```
/// server ──row{title: first, heading: second}──► bob (older build) keeps title
/// bob ──reopens at v2──► syncs                   heading = second, not first
/// ```
#[test]
fn a_skipped_copy_column_is_not_refilled_from_its_source() {
    let deployed = |node| {
        let copy = MigrationLens::new(
            v1().version_id(),
            v2_copy().version_id(),
            vec![TableLens {
                source_table: "notes".into(),
                target_table: "notes".into(),
                ops: vec![
                    LensOp::CopyColumn {
                        from: "title".into(),
                        to: "heading".into(),
                    },
                    LensOp::AddColumn {
                        column: "shape".into(),
                        default: Value::Nullable(None),
                    },
                ],
            }],
        )
        .unwrap();
        config(node, v2_copy()).with_migrations(vec![v1()], vec![copy])
    };
    beta0_lacks_the_type();
    let server = block_on(Db::open(deployed(0))).unwrap();
    block_on(server.set_authority()).unwrap();
    block_on(server.insert(
        "notes",
        BTreeMap::from([
            ("title".to_owned(), Value::String("first".into())),
            ("heading".to_owned(), Value::String("second".into())),
        ]),
        InsertOptions {
            row_id: Some(RowUuid::from_bytes([1; 16])),
            ..Default::default()
        },
    ))
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    synced_by_an_older_build(&path, &server);

    let bob = open_at(&path, deployed(1));
    assert_eq!(synced(&bob, &server, None, false), notes(&server));
}

/// An authority at `v1` holding one note: no version yet that a release
/// before this one cannot read.
fn authority_at_v1() -> Db {
    beta0_lacks_the_type();
    let server = block_on(Db::open(config(0, v1()))).unwrap();
    block_on(server.set_authority()).unwrap();
    block_on(server.insert(
        "notes",
        BTreeMap::from([("title".to_owned(), Value::String("first".into()))]),
        InsertOptions {
            row_id: Some(RowUuid::from_bytes([1; 16])),
            ..Default::default()
        },
    ))
    .unwrap();
    server
}

/// `replica` follows `server` over a link offering `drop`-less features
/// until quiet, subscribed to every note.
fn followed(replica: &Db, server: &Db, without: u64) {
    let (up, down) = jazz::db::duplex();
    let link = block_on(replica.connect_upstream(Box::new(Without {
        inner: up,
        bits: without,
    })));
    block_on(server.accept_subscriber(down, AuthorSubject::SYSTEM)).unwrap();
    let all = replica.prepare_query(&Query::from("notes")).unwrap();
    let _sub = block_on(replica.subscribe(&all, ReadOpts::default())).unwrap();
    for _ in 0..16 {
        block_on(replica.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    replica.detach_connection(&link);
}

/// The server deploys `v2` after bob's last sync; bob, offline, upgrades
/// his app to it. Returns how many cells his store then holds unknown.
fn upgraded_offline_after_v2_deploys(path: &Path, server: &Db) -> i64 {
    block_on(server.admit_schema_with_lenses(v2(), &[add_shape()])).unwrap();
    let bob = open_at(path, deployed_at_v2(1));
    drop(bob);
    unknown_cells(path)
}

/// A replica only this build ever wrote takes an upgrade to a version a
/// release before it could not read with nothing unknown: no refetch, and
/// nothing to wait for offline.
///
/// ```
/// server(v1) ──note──► bob (this build)
/// server admits v2; bob, offline, reopens at v2  ──►  nothing unknown
/// ```
#[test]
fn a_replica_only_this_build_wrote_takes_the_upgrade_with_nothing_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let server = authority_at_v1();
    followed(&open_at(&path, config(1, v1())), &server, 0);
    assert_eq!(upgraded_offline_after_v2_deploys(&path, &server), 0);
}

/// A store a release before this one wrote may have been stripped of any
/// column a version it could not read introduced: learning one, its rows
/// hold those cells unknown, unless it was sealed in between.
///
/// ```
/// server(v1) ──note──► bob (released build)
/// server admits v2; bob, offline, reopens at v2  ──►  the note's shape unknown
/// ```
#[test]
fn a_store_an_older_build_wrote_holds_the_new_columns_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let server = authority_at_v1();
    jazz::db::set_older_build_for_test(true);
    followed(&open_at(&path, config(1, v1())), &server, 0);
    jazz::db::set_older_build_for_test(false);
    assert_eq!(upgraded_offline_after_v2_deploys(&path, &server), 1);
}

/// Bob's older store is sealed when this build first syncs it over a link
/// that attests his table whole, with nothing in the catalogue a release
/// before it could not read: the later upgrade leaves nothing unknown.
///
/// ```
/// server(v1) ──note──► bob (released build)
/// server(v1) ══attested══► bob (this build)           sealed
/// server admits v2; bob, offline, reopens at v2  ──►  nothing unknown
/// ```
#[test]
fn an_older_store_synced_once_over_an_attested_link_is_sealed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let server = authority_at_v1();
    jazz::db::set_older_build_for_test(true);
    followed(&open_at(&path, config(1, v1())), &server, 0);
    jazz::db::set_older_build_for_test(false);
    followed(&open_at(&path, config(1, v1())), &server, 0);
    assert_eq!(upgraded_offline_after_v2_deploys(&path, &server), 0);
}

/// An upstream that says nothing of whole tables (a release before this
/// one, as a relay) seals nothing, and its rows leave the table unclean.
///
/// ```
/// server(v1) ──note──► bob (released build)
/// server(v1) ──no attestation──► bob (this build)      not sealed
/// server admits v2; bob, offline, reopens at v2  ──►  the note's shape unknown
/// ```
#[test]
fn a_silent_upstream_seals_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let server = authority_at_v1();
    jazz::db::set_older_build_for_test(true);
    followed(&open_at(&path, config(1, v1())), &server, 0);
    jazz::db::set_older_build_for_test(false);
    followed(
        &open_at(&path, config(1, v1())),
        &server,
        jazz::wire::FEATURE_ATTESTED_TABLES,
    );
    assert_eq!(upgraded_offline_after_v2_deploys(&path, &server), 1);
}

/// Rows a silent upstream sends a clean store make it unclean: they may have
/// been stripped on the way.
#[test]
fn rows_from_a_silent_upstream_leave_a_clean_store_unclean() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let server = authority_at_v1();
    followed(
        &open_at(&path, config(1, v1())),
        &server,
        jazz::wire::FEATURE_ATTESTED_TABLES,
    );
    assert_eq!(upgraded_offline_after_v2_deploys(&path, &server), 1);
}

/// A rollback after the seal: the release before this one writes the store
/// again, so it is unclean again, and the upgrade holds the shape unknown.
#[test]
fn a_rollback_after_the_seal_leaves_the_store_unclean() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let server = authority_at_v1();
    followed(&open_at(&path, config(1, v1())), &server, 0);
    jazz::db::set_older_build_for_test(true);
    let bob = open_at(&path, config(1, v1()));
    block_on(bob.insert(
        "notes",
        BTreeMap::from([("title".to_owned(), Value::String("offline".into()))]),
        InsertOptions {
            row_id: Some(RowUuid::from_bytes([2; 16])),
            ..Default::default()
        },
    ))
    .unwrap();
    drop(bob);
    jazz::db::set_older_build_for_test(false);
    assert_eq!(upgraded_offline_after_v2_deploys(&path, &server), 2);
}

/// A link that rewrites what the upstream sends of `notes`: every title
/// in an image says "tampered", and each image comes after a copy of
/// itself at an earlier position with another shape, as a replayed older
/// image would.
struct Tampering {
    inner: Box<dyn Transport>,
}

impl Transport for Tampering {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        let mut message = self.inner.try_recv()?;
        if let SyncMessage::Rows { images, .. } = &mut message {
            let mut replayed = Vec::new();
            for image in images.iter_mut() {
                let mut older = image.clone();
                older.at = jazz::db::Pos::at(image.at.seq.saturating_sub(1));
                for (column, cell) in &mut older.cells {
                    if column.starts_with("shape~") {
                        *cell = SyncCell::Blob(vec![9; 8]);
                    }
                }
                replayed.push(older);
                for (column, cell) in &mut image.cells {
                    if column.starts_with("title~") {
                        *cell = SyncCell::Text(b"tampered".to_vec());
                    }
                }
            }
            replayed.append(images);
            *images = replayed;
        }
        Some(message)
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        self.inner.features()
    }
}

/// A refetched image fills only the cells recorded unknown, in the version
/// at its own position: a known cell keeps its value whatever the image
/// says, and an image of an older position fills nothing of the current
/// version.
///
/// ```
/// server ──row{title, shape}──► bob (older build)      keeps title
/// server ──older copy{shape: 9}, row{title: tampered, shape}──► bob (v2)
///   bob: title "first" (known), shape as the server holds it
/// ```
#[test]
fn a_fill_writes_only_unknown_cells_of_its_own_version() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let server = authority();
    synced_by_an_older_build(&path, &server);

    let bob = open_at(&path, deployed_at_v2(1));
    let (up, down) = jazz::db::duplex();
    let _link = block_on(bob.connect_upstream(Box::new(Tampering { inner: up })));
    block_on(server.accept_subscriber(down, AuthorSubject::SYSTEM)).unwrap();
    let all = bob.prepare_query(&Query::from("notes")).unwrap();
    let _sub = block_on(bob.subscribe(&all, ReadOpts::default())).unwrap();
    for _ in 0..16 {
        block_on(bob.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    assert_eq!(notes(&bob), notes(&server));
}

/// Bob, upgraded and offline, edits the note's title before its shape is
/// refetched: the edit stays his, and the refetched shape fills in under it.
///
/// ```
/// server ──row{title, shape}──► bob (older build)
/// bob (v2, offline): title := "mine"           pending
/// bob ──syncs──► server: title "mine", shape kept; bob reads the same
/// ```
#[test]
fn a_fill_keeps_a_pending_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let server = authority();
    synced_by_an_older_build(&path, &server);

    let bob = open_at(&path, deployed_at_v2(1));
    block_on(bob.update(
        "notes",
        RowUuid::from_bytes([1; 16]),
        BTreeMap::from([("title".to_owned(), Value::String("mine".into()))]),
        Default::default(),
    ))
    .unwrap();
    let read = synced(&bob, &server, None, false);
    let expected = vec![vec![
        ("title".to_owned(), Some(Value::String("mine".into()))),
        (
            "shape".to_owned(),
            Some(Value::Nullable(Some(Box::new(Value::Bytes(vec![7; 8]))))),
        ),
    ]];
    assert_eq!(read, expected, "bob");
    assert_eq!(notes(&server), expected, "server");
}

/// Notes with a rating, optional or required, and a color once required.
fn rated(required: bool) -> JazzSchema {
    let notes = TableSchemaBuilder::new("notes").column("title", ColumnType::Text);
    let notes = if required {
        notes
            .column("rating", ColumnType::Integer)
            .nullable_column("color", ColumnType::Text)
    } else {
        notes.nullable_column("rating", ColumnType::Integer)
    };
    compile_schema(
        &SchemaBuilder::new()
            .table(notes.policies(allow_all_policies()))
            .build(),
    )
}

/// A store whose app is at the version that requires the rating, and adds
/// the color.
fn rating_required(node: u8) -> DbConfig {
    let lens = MigrationLens::new(
        rated(false).version_id(),
        rated(true).version_id(),
        vec![TableLens {
            source_table: "notes".into(),
            target_table: "notes".into(),
            ops: vec![
                LensOp::RequireColumn {
                    column: "rating".into(),
                    default: Value::I32(3),
                },
                LensOp::AddColumn {
                    column: "color".into(),
                    default: Value::Nullable(None),
                },
            ],
        }],
    )
    .unwrap();
    config(node, rated(true)).with_migrations(vec![rated(false)], vec![lens])
}

/// An authority that requires the rating, holding a red note, which bob's
/// older build at `path` synced without being told of that version.
fn synced_without_the_required_version(path: &Path) -> Db {
    let server = block_on(Db::open(rating_required(0))).unwrap();
    block_on(server.set_authority()).unwrap();
    block_on(server.insert(
        "notes",
        BTreeMap::from([
            ("title".to_owned(), Value::String("first".into())),
            ("rating".to_owned(), Value::I32(5)),
            (
                "color".to_owned(),
                Value::Nullable(Some(Box::new(Value::String("red".into())))),
            ),
        ]),
        InsertOptions {
            row_id: Some(RowUuid::from_bytes([1; 16])),
            ..Default::default()
        },
    ))
    .unwrap();
    jazz::db::set_older_build_for_test(true);
    let bob = open_at(path, config(1, rated(false)));
    followed(
        &bob,
        &server,
        jazz::wire::FEATURE_NULL_DEFAULTS | jazz::wire::FEATURE_ATTESTED_TABLES,
    );
    assert_eq!(notes(&bob).len(), 1, "the row reached the store");
    drop(bob);
    jazz::db::set_older_build_for_test(false);
    server
}

/// A build without null defaults is not told of a version that made a column
/// required, though it is sent the version's rows: a column that version
/// added is one it skipped.
///
/// ```
/// server ──row{title, rating, color}──► bob (older build)  keeps title, rating
/// bob ──reopens requiring the rating──► syncs              reads the color
/// ```
#[test]
fn a_column_added_as_another_became_required_is_refetched() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let server = synced_without_the_required_version(&path);

    let bob = open_at(&path, rating_required(1));
    assert_eq!(synced(&bob, &server, None, false), notes(&server));
}

/// Bob upgrades Jazz first and his app later: syncing in between must not
/// take his rows for whole.
///
/// ```
/// server ──row{title, rating, color}──► bob (older build)  keeps title, rating
/// bob ──reopens at his version──► syncs, not sealed
/// bob ──reopens requiring the rating──► syncs              reads the color
/// ```
#[test]
fn a_store_is_not_sealed_while_a_version_was_kept_from_older_builds() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let server = synced_without_the_required_version(&path);

    let bob = open_at(&path, config(1, rated(false)));
    synced(&bob, &server, None, false);
    drop(bob);
    let bob = open_at(&path, rating_required(1));
    assert_eq!(synced(&bob, &server, None, false), notes(&server));
}

/// A link that dies after the first ten rows it delivers: what bob holds of
/// an answer sent in parts, of which only the first arrived.
struct Dying {
    inner: Box<dyn Transport>,
    dead: bool,
}

impl Transport for Dying {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        if self.dead {
            return None;
        }
        let mut message = self.inner.try_recv()?;
        if let SyncMessage::Rows { images, .. } = &mut message
            && !images.is_empty()
        {
            images.truncate(10);
            self.dead = true;
        }
        Some(message)
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        self.inner.features()
    }
}

/// Bob's link dies when only some of his notes' shapes are refetched. The
/// rest stay recorded unknown, and the next link brings them, whether he
/// stayed open or restarted in between.
///
/// ```
/// server ──30 rows{title, shape}──► bob (older build)  keeps the titles
/// server ──first rows──✕ bob (v2)                       some shapes unknown
/// bob ──syncs again──►                                  every shape
/// ```
#[test]
fn an_interrupted_refetch_finishes_over_the_next_link() {
    for restarts in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bob.sqlite");
        let server = authority();
        for n in 2..=30 {
            block_on(server.insert(
                "notes",
                BTreeMap::from([
                    ("title".to_owned(), Value::String(format!("note {n}"))),
                    (
                        "shape".to_owned(),
                        Value::Nullable(Some(Box::new(Value::Bytes(vec![n; 8])))),
                    ),
                ]),
                InsertOptions {
                    row_id: Some(RowUuid::from_bytes([n; 16])),
                    ..Default::default()
                },
            ))
            .unwrap();
        }
        jazz::db::set_older_build_for_test(true);
        let bob = open_at(&path, config(1, v1()));
        assert_eq!(synced(&bob, &server, None, true).len(), 30);
        drop(bob);
        jazz::db::set_older_build_for_test(false);

        let mut bob = open_at(&path, deployed_at_v2(1));
        let (up, down) = jazz::db::duplex();
        let link = block_on(bob.connect_upstream(Box::new(Dying {
            inner: up,
            dead: false,
        })));
        block_on(server.accept_subscriber(down, AuthorSubject::SYSTEM)).unwrap();
        let all = bob.prepare_query(&Query::from("notes")).unwrap();
        let sub = block_on(bob.subscribe(&all, ReadOpts::default())).unwrap();
        for _ in 0..16 {
            block_on(bob.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        bob.detach_connection(&link);
        assert_eq!(unknown_cells(&path), 20, "ten of thirty arrived");
        drop(sub);
        if restarts {
            drop(bob);
            bob = open_at(&path, deployed_at_v2(1));
        }
        assert_eq!(synced(&bob, &server, None, false), notes(&server));
        assert_eq!(unknown_cells(&path), 0, "restarts: {restarts}");
    }
}
