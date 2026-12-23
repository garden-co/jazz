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
pub struct RowsRequest {
    /// The table, by the name the app's current schema gives it.
    pub table: String,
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

/// What either route answers, with status 503, when it did part of the work
/// and the same request goes on with the rest: a Durable Object serves
/// nothing else during a request, so it splits a long one. Nothing is
/// removed until a request answers 200.
#[derive(Debug, Serialize)]
pub struct Unfinished {
    error: &'static str,
    unfinished: bool,
}

impl Default for Unfinished {
    fn default() -> Self {
        Self {
            error: "part of the work is done and nothing is removed yet: send the request again",
            unfinished: true,
        }
    }
}

/// The HTTP status a store's refusal answers with: a refusal the caller
/// may retry (a row held by a cross-shard commit, or changed since the
/// last tick, or whose chunks are being fetched) 503; an unknown or unsupported table 400; a store that is
/// not the authority 409.
pub fn refusal_status(error: &jazz::db::Error) -> u16 {
    use jazz::db::ErrorCode;
    if error.reason == Some(jazz::db::Reason::MissingChunks) {
        return 503;
    }
    match error.code {
        ErrorCode::Backpressure => 503,
        ErrorCode::Schema | ErrorCode::Query => 400,
        ErrorCode::Protocol => 409,
        _ => 500,
    }
}
