//! Opening a store under an app with a long migration history
//! (`common::long_lineage`: 80 tables, ~550 columns, 60 migrations), as a
//! browser page's local-first runtime does on every load.

use jazz::db::{Db, DbConfig, DbIdentity, InsertOptions, ReadOpts, block_on};
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::query::Query;
use jazz::schema::JazzSchema;

use crate::common::long_lineage::{self, table_name};

fn config(schemas: &[JazzSchema], lenses: &[jazz::protocol::MigrationLens]) -> DbConfig {
    let (target, earlier) = schemas.split_last().unwrap();
    DbConfig::new(
        target.clone(),
        DbIdentity {
            node: NodeUuid::from_bytes([1; 16]),
            author: AuthorSubject::for_test_bytes([7; 16]),
        },
    )
    .with_migrations(earlier.to_vec(), lenses.to_vec())
}

/// alice opens a fresh store under the newest of 61 schema versions: it is
/// reached along all 60 migrations, and takes writes to a column a late
/// migration added.
///
/// The open's schema hashing is counted, a white-box measure: each version
/// is hashed a bounded number of times, where walking the migrations used
/// to hash every version once per version it scanned past (~versions², a
/// third of the open's time in a browser).
#[test]
fn a_fresh_store_opens_along_a_long_lineage_hashing_each_version_a_few_times() {
    let (schemas, lenses) = long_lineage::lineage();
    let versions = schemas.len() as u64;
    let config = config(&schemas, &lenses);
    let before = jazz::schema::schema_hashes_for_testing();
    let alice = block_on(Db::open(config)).unwrap();
    let hashes = jazz::schema::schema_hashes_for_testing() - before;
    assert!(
        hashes <= 4 * versions,
        "opening hashed {hashes} schemas for {versions} versions"
    );

    // The last migration added `added_59` to this table.
    let table = table_name((59 * 37) % long_lineage::TABLES);
    block_on(alice.insert(
        &table,
        long_lineage::row(schemas.last().unwrap(), &table, "late"),
        InsertOptions::default(),
    ))
    .unwrap();
    let all = alice.prepare_query(&Query::from(table.as_str())).unwrap();
    let rows = block_on(alice.all(&all, ReadOpts::default())).unwrap();
    assert_eq!(rows.len(), 1);
}
