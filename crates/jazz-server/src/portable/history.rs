//! `jazz.truncateHistory` (`POST admin/history/truncate`) and
//! `jazz.eraseRows` (`POST admin/rows/erase`), shared by the native server
//! and the Durable Object host: parse the request, run it on the store
//! ([`jazz::db::Db::truncate_history`], [`jazz::db::Db::erase_rows`]), and
//! answer.

use serde::{Deserialize, Serialize};

/// The truncation route, below `/apps/{app}/`.
pub const ROUTE: &str = "admin/history/truncate";

/// The erasure route, below `/apps/{app}/`.
pub const ERASE_ROUTE: &str = "admin/rows/erase";

/// What the backend asks, of either route.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RowsRequest {
    /// The table, by the name the backend's schema version gives it.
    pub table: String,
    /// The structural hash of the backend's schema version. A backend from
    /// before it was sent leaves it out: `table` is then looked up in the
    /// schema the store opened with.
    #[serde(default)]
    pub schema_hash: Option<String>,
    /// The rows to truncate or erase.
    pub ids: Vec<uuid::Uuid>,
}

impl RowsRequest {
    /// The rows, as the store names them.
    pub fn rows(&self) -> Vec<jazz::ids::RowUuid> {
        self.ids
            .iter()
            .map(|id| jazz::ids::RowUuid::from_bytes(*id.as_bytes()))
            .collect()
    }
}

/// Which of the two routes a request came by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Removal {
    /// [`ROUTE`].
    Truncate,
    /// [`ERASE_ROUTE`].
    Erase,
}

/// Run `request` on `db`, the store's own handle, through the names of the
/// schema version the request states.
pub async fn remove_rows<C: jazz::storage::SqlConnection + Send>(
    db: &jazz::db::Db<C>,
    removal: Removal,
    request: &RowsRequest,
) -> Result<RowsResponse, jazz::db::Error> {
    let named;
    let db = match &request.schema_hash {
        None => db,
        Some(hash) => {
            let hash = jazz::tools::public_schema::SchemaHash::from_hex(hash).ok_or_else(|| {
                jazz::db::Error::new(
                    jazz::db::ErrorCode::Schema,
                    format!("`schemaHash` is not a schema hash: `{hash}`"),
                )
            })?;
            named = db.handle_naming(&hash, &request.table).await?;
            &named
        }
    };
    let rows = request.rows();
    Ok(match removal {
        Removal::Truncate => db.truncate_history(&request.table, &rows).await?.into(),
        Removal::Erase => db.erase_rows(&request.table, &rows).await?.into(),
    })
}

/// What either route answers on success.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RowsResponse {
    /// The position of the version each row got: the truncation's version,
    /// or the erasure's tombstone.
    pub at: u64,
    /// The rows truncated or erased: those of `ids` the table holds (and,
    /// for an erasure, had not erased already).
    pub rows: Vec<uuid::Uuid>,
    /// Versions deleted, over every row and branch.
    pub versions_deleted: u64,
}

fn uuids(rows: &[jazz::ids::RowUuid]) -> Vec<uuid::Uuid> {
    rows.iter()
        .map(|row| uuid::Uuid::from_bytes(*row.0.as_bytes()))
        .collect()
}

impl From<jazz::db::HistoryTruncation> for RowsResponse {
    fn from(truncation: jazz::db::HistoryTruncation) -> Self {
        Self {
            at: truncation.at,
            rows: uuids(&truncation.rows),
            versions_deleted: truncation.versions_deleted,
        }
    }
}

impl From<jazz::db::RowErasure> for RowsResponse {
    fn from(erasure: jazz::db::RowErasure) -> Self {
        Self {
            at: erasure.at,
            rows: uuids(&erasure.rows),
            versions_deleted: erasure.versions_deleted,
        }
    }
}

/// The HTTP status a store's refusal answers with: a refusal the caller
/// may retry (a row held by a cross-shard commit, or changed since the
/// last tick) 503; an unknown or unsupported table 400; a store that is
/// not the authority 409.
pub fn refusal_status(error: &jazz::db::Error) -> u16 {
    use jazz::db::ErrorCode;
    match error.code {
        ErrorCode::Backpressure => 503,
        ErrorCode::Schema | ErrorCode::Query => 400,
        ErrorCode::Protocol => 409,
        _ => 500,
    }
}

// Unit tests: what a request without a hash, or with a bad one, does is
// decided here for both hosts, and an older server's request type is no
// longer reachable through a public API.
#[cfg(test)]
mod tests {
    use super::*;
    use jazz::db::{Db, DbConfig, DbIdentity, block_on};
    use jazz::ids::{AuthorSubject, NodeUuid};
    use jazz::schema::JazzSchema;
    use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

    fn schema(tables: &[&str]) -> JazzSchema {
        let mut builder = SchemaBuilder::new();
        for table in tables {
            builder =
                builder.table(TableSchemaBuilder::new(*table).column("label", ColumnType::Text));
        }
        JazzSchema::new(&builder.build()).unwrap()
    }

    fn ask(db: &Db, body: serde_json::Value) -> Result<RowsResponse, (u16, String)> {
        let request: RowsRequest = serde_json::from_value(body).unwrap();
        block_on(remove_rows(db, Removal::Erase, &request))
            .map_err(|error| (refusal_status(&error), error.message))
    }

    /// A backend from before the hash was sent is answered as before: the
    /// tables of the schema the store opened with are found, one a
    /// migration created is not. With a hash, both are; a hash that is
    /// malformed or of a version never deployed answers 400.
    #[test]
    fn a_request_is_run_in_the_version_it_states() {
        let (opened, migrated) = (schema(&["plants"]), schema(&["plants", "pots"]));
        let hash = jazz::tools::public_schema::SchemaHash::compute(migrated.public_schema());
        let db = block_on(Db::open(DbConfig::new(
            opened.clone(),
            DbIdentity {
                node: NodeUuid::from_bytes([1; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )))
        .unwrap();
        block_on(db.set_authority()).unwrap();
        let lens = jazz::protocol::MigrationLens::new(
            opened.version_id(),
            migrated.version_id(),
            Vec::new(),
        )
        .unwrap();
        block_on(db.admit_schema_with_lenses(migrated, &[lens])).unwrap();

        let ids = serde_json::json!([]);
        let old = |table: &str| ask(&db, serde_json::json!({ "table": table, "ids": ids }));
        let at = |table: &str, hash: &str| {
            ask(
                &db,
                serde_json::json!({ "table": table, "ids": ids, "schemaHash": hash }),
            )
        };
        assert!(old("plants").is_ok());
        assert_eq!(
            old("pots").unwrap_err(),
            (400, "unknown table `pots`".to_owned())
        );
        assert!(at("plants", &hash.to_string()).is_ok());
        assert!(at("pots", &hash.to_string()).is_ok());
        assert_eq!(at("pots", "not-a-hash").unwrap_err().0, 400);
        assert_eq!(at("pots", &"7".repeat(64)).unwrap_err().0, 400);
    }

    /// A server from before the hash reads a newer backend's request, and
    /// ignores the hash.
    #[test]
    fn an_older_server_reads_a_request_that_states_a_version() {
        /// The request as released through 2.0.0-beta.12.
        #[derive(Deserialize)]
        struct OlderRowsRequest {
            table: String,
            ids: Vec<uuid::Uuid>,
        }
        let id = uuid::Uuid::from_bytes([1; 16]);
        let request: OlderRowsRequest = serde_json::from_value(serde_json::json!({
            "table": "plants", "ids": [id], "schemaHash": "7".repeat(64),
        }))
        .unwrap();
        assert_eq!((request.table.as_str(), request.ids), ("plants", vec![id]));
    }
}
