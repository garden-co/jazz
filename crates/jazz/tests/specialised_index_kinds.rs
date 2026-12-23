//! The real kinds of specialised indexes (SPEC 20.10) through a store:
//! text (analyzer `jazz-text/1:en`, field weights, prefix), geo (radius and
//! box, antimeridian included) and vector (cosine), searched with the
//! public query builders. Their pure parts (analysis, impacts, cells,
//! covers, scores) are tested in `jazz-index`; these tests pin what a
//! search through a store returns.

use jazz_types::legacy_test_future::ResultFutureExt;
use std::collections::BTreeMap;

use jazz::db::{Db, DbConfig, DbIdentity, FileOptions, InsertOptions, ReadOpts, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{IndexOp, MatchMode, Query};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder, TextField, VectorMetric};

use crate::common::{allow_all_policies, compile_schema};

/// `places(name, about?, location, embedding)` with `search` over name
/// (weight 4) and about (1), `near` over the location point and `similar` over the
/// embedding (cosine).
fn schema_with(name_weight: u8) -> JazzSchema {
    schema_with_fields(TextField::weight(name_weight), TextField::weight(1))
}

/// [`schema_with`] with each text field's weight and reference length.
fn schema_with_fields(name: TextField, about: TextField) -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("places")
                    .column("name", ColumnType::Text)
                    .nullable_column("about", ColumnType::Text)
                    .column("location", ColumnType::Point)
                    .column("embedding", ColumnType::Vector { dimensions: 3 })
                    .policies(allow_all_policies())
                    .text_index(
                        "search",
                        [("name", name), ("about", about)],
                        "jazz-text/1:en",
                        true,
                    )
                    .geo_index("near", "location")
                    .vector_index("similar", "embedding", VectorMetric::Cosine),
            )
            .build(),
    )
}

fn config(schema: JazzSchema) -> DbConfig {
    jazz::use_test_kinds(false);
    DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([1; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )
}

fn open() -> Db {
    block_on(Db::open(config(schema_with(4)))).unwrap()
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn f32le(v: [f32; 3]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

fn place(
    db: &Db,
    id: u8,
    name: &str,
    about: Option<&str>,
    lat: f64,
    lng: f64,
    embedding: [f32; 3],
) {
    block_on(
        db.insert(
            "places",
            BTreeMap::from([
                ("name".to_owned(), Value::String(name.to_owned())),
                (
                    "about".to_owned(),
                    Value::Nullable(about.map(|a| Box::new(Value::String(a.to_owned())))),
                ),
                (
                    "location".to_owned(),
                    Value::Bytes(
                        jazz::records::encode_point_f64le(lng, lat)
                            .unwrap()
                            .to_vec(),
                    ),
                ),
                ("embedding".to_owned(), Value::Bytes(f32le(embedding))),
            ]),
            InsertOptions {
                row_id: Some(row(id)),
                ..Default::default()
            },
        ),
    )
    .unwrap();
}

/// Berlin, Potsdam, Hamburg, a café in Suva (Fiji, 178.4°E) and one in
/// Apia (Samoa, 171.8°W).
fn seed(db: &Db) {
    place(
        db,
        1,
        "Berlin",
        Some("capital, running club"),
        52.52,
        13.405,
        [1.0, 0.0, 0.0],
    );
    place(
        db,
        2,
        "Potsdam",
        Some("palaces near Berlin"),
        52.39,
        13.065,
        [0.9, 0.1, 0.0],
    );
    place(
        db,
        3,
        "Hamburg",
        Some("harbour"),
        53.55,
        9.993,
        [0.0, 1.0, 0.0],
    );
    place(db, 4, "Café Suva", None, -18.14, 178.44, [0.0, 0.0, 1.0]);
    place(
        db,
        5,
        "Apia runners",
        Some("café by the sea"),
        -13.83,
        -171.76,
        [0.0, 0.2, 1.0],
    );
}

fn ids(db: &Db, query: &Query) -> Vec<u8> {
    try_ids(db, query).unwrap()
}

fn try_ids(db: &Db, query: &Query) -> Result<Vec<u8>, jazz::db::Error> {
    let prepared = db.prepare_query(query)?;
    Ok(block_on(db.all(&prepared, ReadOpts::default()))?
        .iter()
        .map(|row| row.row_uuid().0.as_bytes()[0])
        .collect())
}

fn text(words: &str) -> Query {
    Query::from("places").search(
        "search",
        IndexOp::Match {
            text: words.into(),
            mode: MatchMode::All,
        },
    )
}

/// Text matches every query term in some field, after analysis
/// (lowercasing, diacritic folding, English stemming); a field's weight
/// ranks a match in the name above one in the description; with `prefix`
/// the last word also matches as the start of a term.
#[test]
fn text_search_analyzes_weighs_and_completes_prefixes() {
    let db = open();
    seed(&db);
    // "Berlin" is in Berlin's name (4) and Potsdam's description (1).
    assert_eq!(ids(&db, &text("berlin")), [1, 2]);
    // Folding: "cafe" finds "Café", in a name (Suva) above a description.
    assert_eq!(ids(&db, &text("CAFE")), [4, 5]);
    // Stemming: "runner" and "running" both stem to a term starting "run".
    assert_eq!(ids(&db, &text("run")), [5, 1]);
    // Every term must match: AND.
    assert_eq!(ids(&db, &text("berlin palaces")), [2]);
    assert_eq!(ids(&db, &text("berlin harbour")), Vec::<u8>::new());
    // A prefix completes the last word only.
    assert_eq!(ids(&db, &text("harb")), [3]);
    let error = try_ids(&db, &text("¡¿!")).expect_err("no terms");
    assert!(error.message.contains("no terms after analysis"), "{error}");
    // An edit re-indexes the row.
    block_on(db.update(
        "places",
        row(3),
        BTreeMap::from([("about".to_owned(), Value::Nullable(None))]),
        Default::default(),
    ))
    .unwrap();
    assert_eq!(ids(&db, &text("harbour")), Vec::<u8>::new());
}

/// A radius search returns the points within it, nearest first; a box
/// returns the points inside it by id, also across the antimeridian.
/// Out-of-range regions are refused.
#[test]
fn geo_search_finds_points_in_a_radius_or_a_box() {
    let db = open();
    seed(&db);
    let radius = |lat: f64, lng: f64, meters: f64| {
        Query::from("places").search("near", IndexOp::WithinRadius { lat, lng, meters })
    };
    // Potsdam is ~26 km from central Berlin, Hamburg ~255 km.
    assert_eq!(ids(&db, &radius(52.5, 13.4, 50_000.0)), [1, 2]);
    assert_eq!(ids(&db, &radius(52.4, 13.0, 50_000.0)), [2, 1]);
    assert_eq!(ids(&db, &radius(52.5, 13.4, 300_000.0)), [1, 2, 3]);
    let boxed = |south: f64, west: f64, north: f64, east: f64| {
        Query::from("places").search(
            "near",
            IndexOp::WithinBox {
                south,
                west,
                north,
                east,
            },
        )
    };
    assert_eq!(ids(&db, &boxed(50.0, 5.0, 55.0, 15.0)), [1, 2, 3]);
    assert_eq!(ids(&db, &boxed(52.0, 10.0, 55.0, 15.0)), [1, 2]);
    // From 170°E across the antimeridian to 170°W.
    assert_eq!(ids(&db, &boxed(-20.0, 170.0, -10.0, -170.0)), [4, 5]);
    let error = try_ids(&db, &radius(52.5, 13.4, 2_000_000.0)).expect_err("too far");
    assert!(error.message.contains("radius"), "{error}");
}

/// A vector search keeps the `k` rows most similar to the query by
/// cosine, best first, among the rows the store holds.
#[test]
fn vector_search_keeps_the_k_most_similar_rows() {
    let db = open();
    seed(&db);
    let nearest = |vector: [f32; 3], k: u32| {
        Query::from("places").search(
            "similar",
            IndexOp::Nearest {
                vector: vector.to_vec(),
                k,
            },
        )
    };
    assert_eq!(ids(&db, &nearest([1.0, 0.0, 0.0], 2)), [1, 2]);
    // Cosine ignores length.
    assert_eq!(ids(&db, &nearest([0.0, 0.0, 7.0], 2)), [4, 5]);
    let error = try_ids(&db, &nearest([0.0, 0.0, 0.0], 2)).expect_err("zero vector");
    assert!(
        error
            .message
            .contains("a cosine query vector cannot be zero"),
        "{error}"
    );
    let error = try_ids(
        &db,
        &Query::from("places").search(
            "similar",
            IndexOp::Nearest {
                vector: vec![1.0, 0.0],
                k: 2,
            },
        ),
    )
    .expect_err("wrong dimension");
    assert!(
        error.message.contains("2 dimensions; the index has 3"),
        "{error}"
    );
}

/// An index outlives its store's process: a reopened store searches it
/// without rebuilding, and one reopened with a changed declaration
/// rebuilds it before answering (a client builds at once).
#[test]
fn indexes_persist_across_reopens_and_rebuild_when_declared_anew() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("places.sqlite");
    let db = block_on(Db::open_at(
        config(schema_with(4)),
        &path,
        FileOptions::default(),
    ))
    .unwrap();
    seed(&db);
    drop(db);
    let db = block_on(Db::open_at(
        config(schema_with(4)),
        &path,
        FileOptions::default(),
    ))
    .unwrap();
    assert_eq!(ids(&db, &text("berlin")), [1, 2]);
    drop(db);
    // Weighting the description above the name reorders the same rows.
    let db = block_on(Db::open_at(
        config(schema_with(1)),
        &path,
        FileOptions::default(),
    ))
    .unwrap();
    assert_eq!(
        ids(&db, &text("berlin")),
        [1, 2],
        "equal weights: ties by id"
    );
    let rows: i64 = rusqlite::Connection::open(&path)
        .unwrap()
        .query_row("SELECT count(*) FROM _jazz_ix WHERE state = 1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(rows, 3, "every index is built");
}

/// Index maintenance is total (`INV-IX-7`): a value a kind cannot index
/// (a zero vector under `cosine`) leaves its row unindexed, never fails
/// the write that carries it, here a version synced from the authority.
#[test]
fn a_synced_value_the_index_cannot_take_applies_and_does_not_match() {
    let server = block_on(Db::open(config(schema_with(4)))).unwrap();
    block_on(server.set_authority()).unwrap();
    seed(&server);
    place(&server, 6, "Nowhere", None, 0.0, 0.0, [0.0, 0.0, 0.0]);
    let bob = block_on(Db::open(DbConfig::new(
        schema_with(4),
        DbIdentity {
            node: NodeUuid::from_bytes([2; 16]),
            author: AuthorSubject::for_test_bytes([0xb0; 16]),
        },
    )))
    .unwrap();
    let (up, down) = jazz::db::duplex();
    let _link = block_on(bob.connect_upstream(up));
    server
        .accept_subscriber(down, AuthorSubject::for_test_bytes([0xb0; 16]))
        .unwrap();
    let all = bob.prepare_query(&Query::from("places")).unwrap();
    let _sub = block_on(bob.subscribe(&all, ReadOpts::default())).unwrap();
    for _ in 0..8 {
        block_on(bob.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    assert_eq!(ids(&bob, &Query::from("places")), [1, 2, 3, 4, 5, 6]);
    let nearest = Query::from("places").search(
        "similar",
        IndexOp::Nearest {
            vector: vec![0.0, 0.0, 1.0],
            k: 10,
        },
    );
    // Rows 1-3 are orthogonal to the query: equal scores, ordered by id.
    assert_eq!(ids(&bob, &nearest), [4, 5, 1, 2, 3], "row 6 is not indexed");
    assert_eq!(
        ids(&bob, &text("nowhere")),
        [6],
        "its other indexes take it"
    );
}

/// `notes(title)` with a text index over it, under `column`'s name.
fn renamed(column: &str) -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column(column, ColumnType::Text)
                    .policies(allow_all_policies())
                    .text_index("search", [(column, 1)], "jazz-text/1:en", false),
            )
            .build(),
    )
}

/// A migration reaches the index too: a store that moves to a version
/// renaming an indexed column (its stored column unchanged) keeps the index
/// as built, since its recorded declaration names stored columns, and goes
/// on maintaining it under the new name.
#[test]
fn a_migration_renaming_an_indexed_column_keeps_its_index() {
    use jazz::protocol::{LensOp, MigrationLens, TableLens};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("notes.sqlite");
    let (v1, v2) = (renamed("title"), renamed("name"));
    let lens = MigrationLens::new(
        v1.version_id(),
        v2.version_id(),
        vec![TableLens {
            source_table: "notes".into(),
            target_table: "notes".into(),
            ops: vec![LensOp::RenameColumn {
                from: "title".into(),
                to: "name".into(),
            }],
        }],
    )
    .unwrap();
    let with = |schema: &JazzSchema| {
        config(schema.clone()).with_migrations(vec![v1.clone(), v2.clone()], vec![lens.clone()])
    };
    let search = |db: &Db, words: &str| {
        ids(
            db,
            &Query::from("notes").search(
                "search",
                IndexOp::Match {
                    text: words.into(),
                    mode: MatchMode::All,
                },
            ),
        )
    };
    let db = block_on(Db::open_at(with(&v1), &path, FileOptions::default())).unwrap();
    for (n, title) in [(1, "garden plans"), (2, "tomato soup")] {
        block_on(db.insert(
            "notes",
            BTreeMap::from([("title".to_owned(), Value::String(title.into()))]),
            InsertOptions {
                row_id: Some(row(n)),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    drop(db);
    let db = block_on(Db::open_at(with(&v2), &path, FileOptions::default())).unwrap();
    let built: i64 = rusqlite::Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT state FROM _jazz_ix WHERE name = 'search'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(built, 1, "not rebuilt");
    assert_eq!(search(&db, "garden"), [1]);
    block_on(db.update(
        "notes",
        row(2),
        BTreeMap::from([("name".to_owned(), Value::String("garden soup".into()))]),
        Default::default(),
    ))
    .unwrap();
    assert_eq!(search(&db, "garden"), [1, 2]);
}

/// The real text kind under both modes: `Any` returns every row holding a
/// query term, ranked by the impacts it holds; `All` only rows holding all.
#[test]
fn text_search_any_returns_rows_with_some_terms_ranked_by_how_many() {
    let db = open();
    seed(&db);
    let any = |words: &str| {
        Query::from("places").search(
            "search",
            IndexOp::Match {
                text: words.into(),
                mode: MatchMode::Any,
            },
        )
    };
    // Berlin: "berlin" in its name (weight 4). Hamburg: "harbour", the one
    // word of its description, outranks Potsdam's "berlin", one of three
    // words in its own (a shorter field gives a term more impact).
    assert_eq!(ids(&db, &any("berlin harbour")), [1, 3, 2]);
    assert_eq!(ids(&db, &text("berlin harbour")), Vec::<u8>::new());
    assert_eq!(ids(&db, &any("palaces berlin")), [1, 2]);
    assert_eq!(ids(&db, &any("nowhere")), Vec::<u8>::new());
}

/// A text field's reference length is part of its declaration: a store
/// reopened with another length records a new declaration and rebuilds the
/// index over every row.
#[test]
fn a_changed_field_length_rebuilds_the_index() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("places.sqlite");
    let open_with = |about: TextField| {
        block_on(Db::open_at(
            config(schema_with_fields(TextField::weight(4), about)),
            &path,
            FileOptions::default(),
        ))
        .unwrap()
    };
    let any = |words: &str| {
        Query::from("places").search(
            "search",
            IndexOp::Match {
                text: words.into(),
                mode: MatchMode::Any,
            },
        )
    };
    let decl = || -> Vec<u8> {
        rusqlite::Connection::open(&path)
            .unwrap()
            .query_row("SELECT decl FROM _jazz_ix WHERE name = 'search'", [], |r| {
                r.get(0)
            })
            .unwrap()
    };
    let db = open_with(TextField::weight(1));
    seed(&db);
    let ranked = ids(&db, &any("palaces harbour"));
    drop(db);
    let before = decl();
    let db = open_with(TextField {
        weight: 1,
        length: 1,
    });
    assert_ne!(decl(), before, "a new declaration, rebuilt");
    assert_eq!(ids(&db, &any("palaces harbour")).len(), ranked.len());
    assert_eq!(ids(&db, &text("berlin")), [1, 2], "every row indexed again");
}

/// A text search's cost is capped (SPEC 20.12), each cap refused with a
/// typed error before the search runs: a query over 1 KiB or 32 terms
/// (`search_query_too_long`, the analyzer's caps), a prefix standing for
/// more than 1 000 indexed terms, and more than 200 000 postings to read
/// (`search_too_broad`; lowered here to reach it). A word both whole and
/// the prefix counts once.
#[test]
fn text_search_costs_are_capped() {
    let db = open();
    seed(&db);
    let refused = |words: &str| {
        try_ids(&db, &text(words))
            .expect_err("refused")
            .reason
            .map(|reason| reason.as_str())
    };
    assert_eq!(refused(&"a".repeat(1100)), Some("search_query_too_long"));
    let many: Vec<String> = (0..33).map(|n| format!("w{n}")).collect();
    assert_eq!(refused(&many.join(" ")), Some("search_query_too_long"));

    let words: Vec<String> = (0..1001).map(|n| format!("ab{n:04}x")).collect();
    place(
        &db,
        9,
        "Abacus",
        Some(&words.join(" ")),
        0.0,
        0.0,
        [1.0, 1.0, 1.0],
    );
    assert_eq!(refused("ab"), Some("search_too_broad"));
    assert_eq!(
        ids(&db, &text("ab0001x")),
        [9],
        "a whole term is not a prefix"
    );

    jazz::set_postings_cap_for_test(Some(1));
    // "berlin" has two postings (Berlin, Potsdam).
    assert_eq!(refused("berlin"), Some("search_too_broad"));
    jazz::set_postings_cap_for_test(None);
    assert_eq!(ids(&db, &text("berlin")), [1, 2]);

    // "run run": a word that is both a whole term and the prefix keeps both
    // slots (under `All` a row needs the whole term `run`, which Berlin's
    // "running" stems to and Apia's "runners" does not), and a posting
    // serving both counts once in the score.
    assert_eq!(ids(&db, &text("run run")), [1]);
    assert_eq!(ids(&db, &text("run")), [5, 1]);
}

/// Under `All`, every slot needs its own match: "running run" needs the
/// term `run` (the stem of "running") and a term starting with "run". A row
/// holding only "runway" fills the prefix slot but not the whole-term one,
/// so it does not match; under `Any` it does.
#[test]
fn every_slot_of_an_all_search_needs_its_own_match() {
    let db = open();
    place(&db, 1, "Runway", None, 0.0, 0.0, [1.0, 0.0, 0.0]);
    place(&db, 2, "Running club", None, 0.0, 0.0, [1.0, 0.0, 0.0]);
    assert_eq!(ids(&db, &text("running run")), [2]);
    let any = Query::from("places").search(
        "search",
        IndexOp::Match {
            text: "running run".into(),
            mode: MatchMode::Any,
        },
    );
    // The one-word "Runway" ranks its term above "Running club"'s.
    assert_eq!(ids(&db, &any), [1, 2]);
}

/// A store checks its queue triggers when it opens and recreates any that
/// are missing (a file another tool edited, say), so writes after the
/// reopen reach the index again.
#[test]
fn a_reopened_store_recreates_missing_queue_triggers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("places.sqlite");
    let db = block_on(Db::open_at(
        config(schema_with(4)),
        &path,
        FileOptions::default(),
    ))
    .unwrap();
    seed(&db);
    drop(db);
    let triggers = || -> i64 {
        rusqlite::Connection::open(&path)
            .unwrap()
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type = 'trigger' AND name LIKE '%jazz\\_ix\\_%' ESCAPE '\\'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    };
    assert_eq!(triggers(), 3);
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "DROP TRIGGER \"places__jazz_ix_ins\"; DROP TRIGGER \"places__jazz_ix_upd\";",
        )
        .unwrap();
    let db = block_on(Db::open_at(
        config(schema_with(4)),
        &path,
        FileOptions::default(),
    ))
    .unwrap();
    assert_eq!(triggers(), 3, "recreated on open");
    place(&db, 7, "Leipzig", None, 51.34, 12.37, [1.0, 0.0, 0.0]);
    assert_eq!(ids(&db, &text("leipzig")), [7]);
}

/// Vector and point columns compare whole (SPEC 20.1): the engine accepts
/// `eq`, `ne`, `in`, `notIn` and `isNull` on them, and refuses a range,
/// `contains` and `orderBy`, whose bytes mean nothing for either
/// (`column_operators.rs` pins the table's wording).
#[test]
fn vector_and_point_columns_compare_only_whole() {
    use jazz::query::{Operand, OrderDirection, Predicate};
    let db = open();
    let point = Value::Bytes(
        jazz::records::encode_point_f64le(13.4, 52.5)
            .unwrap()
            .to_vec(),
    );
    let vector = Value::Bytes(
        [1.0f32, 0.0, 0.0]
            .iter()
            .flat_map(|x| x.to_le_bytes())
            .collect(),
    );
    let run = |query: Query| {
        db.prepare_query(&query)
            .and_then(|prepared| block_on(db.all(&prepared, ReadOpts::default())))
            .map(|rows| rows.len())
    };
    for (column, value) in [("location", point), ("embedding", vector)] {
        let c = || Operand::Column(column.into());
        let v = || Operand::Literal(value.clone());
        let filtered = |predicate: Predicate| Query::from("places").filter(predicate);
        for (op, query) in [
            ("eq", filtered(Predicate::Eq(c(), v()))),
            ("ne", filtered(Predicate::Ne(c(), v()))),
            ("in", filtered(Predicate::In(c(), vec![v()]))),
            (
                "notIn",
                filtered(Predicate::Not(Box::new(Predicate::In(c(), vec![v()])))),
            ),
            ("isNull", filtered(Predicate::IsNull(c()))),
        ] {
            assert!(run(query).is_ok(), "{column} {op}");
        }
        for (op, query) in [
            ("gt", filtered(Predicate::Gt(c(), v()))),
            ("gte", filtered(Predicate::Gte(c(), v()))),
            ("lt", filtered(Predicate::Lt(c(), v()))),
            ("lte", filtered(Predicate::Lte(v(), c()))),
            ("contains", filtered(Predicate::Contains(c(), v()))),
            (
                "orderBy",
                Query::from("places").order_by(column, OrderDirection::Asc),
            ),
        ] {
            let error = run(query).expect_err(&format!("{column} {op}"));
            assert!(
                error.message.contains("does not support") || error.message.contains("orderBy"),
                "{column} {op}: {error}"
            );
        }
    }
}

/// The same refusals reach every other carrier of a comparison: a read
/// policy's range or `contains`, a relation predicate's range or
/// `contains`, and an aggregate's order or `min`/`max`/`sum`/`avg` over a
/// vector or point column. Equality, grouping and `count` stay allowed.
/// Policies are refused when the schema is compiled (the model's policy
/// check); the engine refuses them again where it compiles them, for
/// carriers that reach it unchecked.
#[test]
fn vector_and_point_refusals_reach_policies_relations_and_aggregates() {
    use jazz::query::OrderDirection;
    use jazz::tools::public_schema::{
        RelationCmpOp, RelationColumnRef, RelationExpr, RelationPredicate, RelationProjectColumn,
        RelationProjectExpr, RelationRowIdRef, RelationValueRef,
    };
    use jazz::tools::{CmpOp, PolicyExpr, PolicyValue, TablePolicies};

    let reader = AuthorSubject::for_test_bytes([0xb0; 16]);
    // A read of `places` as `reader` under read policy `read`, or why the
    // schema or the read was refused.
    let read_under = |read: PolicyExpr| -> Result<usize, String> {
        let source = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("places")
                    .column("name", ColumnType::Text)
                    .nullable_column("location", ColumnType::Point)
                    .nullable_column("embedding", ColumnType::Vector { dimensions: 3 })
                    .policies(
                        TablePolicies::new()
                            .with_select(read)
                            .with_insert(PolicyExpr::True),
                    ),
            )
            .build();
        let schema = JazzSchema::new(&source).map_err(|error| error.to_string())?;
        let db = block_on(Db::open(config(schema))).map_err(|error| error.to_string())?;
        let prepared = db
            .prepare_query(&Query::from("places"))
            .map_err(|error| error.to_string())?;
        block_on(db.all_for_identity(&prepared, ReadOpts::default(), reader))
            .map(|rows| rows.len())
            .map_err(|error| error.to_string())
    };
    let refused = |result: Result<usize, String>, case: &str| {
        let error = result.expect_err(case);
        assert!(
            error.contains("does not support")
                || error.contains("cannot be used in orderBy")
                || error.contains("operand type mismatch"),
            "{case}: {error}"
        );
    };
    for column in ["location", "embedding"] {
        let literal = PolicyValue::Literal(jazz::tools::Value::Bytea(vec![0; 12]));
        refused(
            read_under(PolicyExpr::Cmp {
                column: column.into(),
                op: CmpOp::Gt,
                value: literal.clone(),
            }),
            &format!("policy range on {column}"),
        );
        refused(
            read_under(PolicyExpr::Contains {
                column: column.into(),
                value: literal.clone(),
            }),
            &format!("policy contains on {column}"),
        );
        // Against a claim, and on the right of a comparison: another row's
        // value, whatever the type of the column it is compared with.
        let of_row = |column: &str| {
            PolicyValue::SessionRef(vec!["__jazz_outer_row".to_owned(), column.to_owned()])
        };
        let exists_place = |condition: PolicyExpr| PolicyExpr::Exists {
            table: "places".into(),
            condition: Box::new(condition),
        };
        for op in [CmpOp::Lt, CmpOp::Le, CmpOp::Gt, CmpOp::Ge] {
            let claim = PolicyValue::SessionRef(vec!["claims".to_owned(), "level".to_owned()]);
            let case = format!("policy {op:?} of {column} and a claim");
            refused(
                read_under(PolicyExpr::Cmp {
                    column: column.into(),
                    op: op.clone(),
                    value: claim,
                }),
                &case,
            );
            for left in ["name", column] {
                let case = format!("policy {left} {op:?} another row's {column}");
                let error = read_under(exists_place(PolicyExpr::Cmp {
                    column: left.into(),
                    op: op.clone(),
                    value: of_row(column),
                }))
                .expect_err(&case);
                assert!(
                    error.contains("core schema policies only support"),
                    "{case}: {error}"
                );
            }
        }
        assert!(
            read_under(exists_place(PolicyExpr::Cmp {
                column: column.into(),
                op: CmpOp::Eq,
                value: of_row(column),
            }))
            .is_ok(),
            "policy {column} equal to another row's"
        );
        assert!(
            read_under(PolicyExpr::IsNotNull {
                column: column.into(),
            })
            .is_ok(),
            "policy isNotNull on {column}"
        );

        let place = |column: &str| RelationColumnRef {
            scope: Some("p".to_owned()),
            column: column.to_owned(),
        };
        let exists = |predicate: RelationPredicate| PolicyExpr::ExistsRel {
            rel: RelationExpr::Filter {
                input: Box::new(RelationExpr::TableScan {
                    table: "places".into(),
                    alias: Some("p".to_owned()),
                }),
                predicate,
            },
        };
        refused(
            read_under(exists(RelationPredicate::Cmp {
                left: place(column),
                op: RelationCmpOp::Lt,
                right: RelationValueRef::Literal(serde_json::json!(1)),
            })),
            &format!("relation range on {column}"),
        );
        refused(
            read_under(exists(RelationPredicate::Contains {
                left: place(column),
                right: RelationValueRef::Literal(serde_json::json!(1)),
            })),
            &format!("relation contains on {column}"),
        );
        assert!(
            read_under(exists(RelationPredicate::IsNotNull {
                column: place(column),
            }))
            .is_ok(),
            "relation isNotNull on {column}"
        );

        let db = open();
        let run = |query: Query| {
            db.prepare_query(&query)
                .and_then(|prepared| block_on(db.all(&prepared, ReadOpts::default())))
                .map(|rows| rows.len())
                .map_err(|error| error.to_string())
        };
        // A relation query's own predicates.
        for (name, predicate) in [
            (
                "range",
                RelationPredicate::Cmp {
                    left: place(column),
                    op: RelationCmpOp::Ge,
                    right: RelationValueRef::Literal(serde_json::json!(1)),
                },
            ),
            (
                "contains",
                RelationPredicate::Contains {
                    left: place(column),
                    right: RelationValueRef::Literal(serde_json::json!(1)),
                },
            ),
        ] {
            let mut query = Query::from("places");
            query.relation = Some(jazz::query::RelationQuery {
                rel: RelationExpr::Project {
                    input: Box::new(RelationExpr::Filter {
                        input: Box::new(RelationExpr::TableScan {
                            table: "places".into(),
                            alias: Some("p".to_owned()),
                        }),
                        predicate,
                    }),
                    columns: std::iter::once(RelationProjectColumn {
                        alias: "id".into(),
                        expr: RelationProjectExpr::RowId(RelationRowIdRef::Current),
                    })
                    .chain(["name", "about", "location", "embedding"].map(|name| {
                        RelationProjectColumn {
                            alias: name.into(),
                            expr: RelationProjectExpr::Column(place(name)),
                        }
                    }))
                    .collect(),
                },
            });
            refused(run(query), &format!("relation query {name} on {column}"));
        }
        assert!(run(Query::from("places").count().group_by(column)).is_ok());
        refused(
            run(Query::from("places")
                .count()
                .group_by(column)
                .order_by(column, OrderDirection::Asc)),
            &format!("aggregate ordered by {column}"),
        );
        for (name, query) in [
            ("min", Query::from("places").min(column)),
            ("max", Query::from("places").max(column)),
            ("sum", Query::from("places").sum(column)),
            ("avg", Query::from("places").avg(column)),
        ] {
            refused(run(query), &format!("{name} of {column}"));
        }
    }
}

/// A live search's re-check reads the changed row's shadow rows and no
/// others (SPEC 20.8, `INV-IX-4`), so its statements' work is the same
/// however many unchanged rows match: in every kind, and for text in both
/// modes and with a prefix.
///
/// ```
/// alice subscribes ──► n matching places
/// bob edits one ─────► re-check: 1 row, whatever n is
/// ```
#[test]
fn a_live_recheck_reads_only_the_changed_row() {
    let any = |words: &str, mode| IndexOp::Match {
        text: words.into(),
        mode,
    };
    let cases = [
        ("text any", "search", any("garden", MatchMode::Any)),
        ("text all", "search", any("garden plans", MatchMode::All)),
        ("text prefix", "search", any("garden pla", MatchMode::All)),
        (
            "geo radius",
            "near",
            IndexOp::WithinRadius {
                lat: 52.52,
                lng: 13.405,
                meters: 100_000.0,
            },
        ),
        (
            "geo box",
            "near",
            IndexOp::WithinBox {
                south: 50.0,
                west: 10.0,
                north: 55.0,
                east: 16.0,
            },
        ),
        (
            "vector",
            "similar",
            IndexOp::Nearest {
                vector: vec![1.0, 0.0, 0.0],
                k: 5,
            },
        ),
    ];
    let holding = |n: u32| {
        let db = open();
        block_on(async {
            let tx = db.mergeable_tx().await?;
            for i in 0..n {
                let mut id = [0; 16];
                id[..4].copy_from_slice(&i.to_be_bytes());
                tx.insert(
                    "places",
                    BTreeMap::from([
                        ("name".to_owned(), Value::String("garden plans".into())),
                        (
                            "location".to_owned(),
                            Value::Bytes(
                                jazz::records::encode_point_f64le(13.405, 52.52)
                                    .unwrap()
                                    .to_vec(),
                            ),
                        ),
                        ("embedding".to_owned(), Value::Bytes(f32le([1.0, 0.0, 0.0]))),
                    ]),
                    InsertOptions {
                        row_id: Some(RowUuid::from_bytes(id)),
                        ..Default::default()
                    },
                )
                .await?;
            }
            tx.commit().await
        })
        .unwrap();
        block_on(db.tick()).unwrap();
        db
    };
    let (few, many) = (holding(32), holding(1024));
    let mut over = Vec::new();
    for (case, index, op) in cases {
        for limit in [None, Some(5)] {
            let work = |db: &Db| {
                let mut query = Query::from("places").search(index, op.clone());
                if let Some(limit) = limit {
                    query = query.limit(limit);
                }
                let prepared = db.prepare_query(&query).unwrap();
                let mut live = block_on(db.subscribe(&prepared, ReadOpts::default())).unwrap();
                block_on(db.tick()).unwrap();
                while live.try_next_event().is_some() {}
                jazz::db::take_vm_steps_for_test();
                // The first row by id, so in every window; a new value each
                // time, so every case has a change to deliver.
                block_on(db.update(
                    "places",
                    RowUuid::from_bytes([0; 16]),
                    BTreeMap::from([(
                        "about".to_owned(),
                        Value::Nullable(Some(Box::new(Value::String(format!("{case} {limit:?}"))))),
                    )]),
                    Default::default(),
                ))
                .unwrap();
                block_on(db.tick()).unwrap();
                let steps = jazz::db::take_vm_steps_for_test();
                assert!(live.try_next_event().is_some(), "{case}: no delta");
                steps
            };
            let (small, large) = (work(&few), work(&many));
            assert!(small > 0, "{case}: nothing counted");
            if large > small * 2 {
                over.push(format!("{case} limit {limit:?}: {small} steps, {large}"));
            }
        }
    }
    assert!(
        over.is_empty(),
        "one changed row's re-check grows with the matches (32, 1024): {over:#?}"
    );
}
