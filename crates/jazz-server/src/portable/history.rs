//! `jazz.truncateHistory` (`POST admin/history/truncate`), shared by the
//! native server and the Durable Object host: parse the request, truncate
//! on the store ([`jazz::db::Db::truncate_history`]), and answer.

use serde::{Deserialize, Serialize};

/// The admin route, below `/apps/{app}/`.
pub const ROUTE: &str = "admin/history/truncate";

/// What the backend asks.
#[derive(Debug, Deserialize)]
pub struct TruncateHistoryRequest {
    /// The table, by the name the app's current schema gives it.
    pub table: String,
    /// The rows whose history to truncate.
    pub ids: Vec<uuid::Uuid>,
}

impl TruncateHistoryRequest {
    /// The rows, as the store names them.
    pub fn rows(&self) -> Vec<jazz::ids::RowUuid> {
        self.ids
            .iter()
            .map(|id| jazz::ids::RowUuid::from_bytes(*id.as_bytes()))
            .collect()
    }
}

/// What it answers on success.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TruncateHistoryResponse {
    /// The operation id recorded with each truncated row.
    pub operation: uuid::Uuid,
    /// The position below which the rows' history is now missing.
    pub floor: u64,
    /// The rows truncated: those of `ids` the table holds.
    pub rows: Vec<uuid::Uuid>,
    pub versions_deleted: u64,
}

impl From<jazz::db::HistoryTruncation> for TruncateHistoryResponse {
    fn from(truncation: jazz::db::HistoryTruncation) -> Self {
        Self {
            operation: uuid::Uuid::from_bytes(truncation.op),
            floor: truncation.floor,
            rows: truncation
                .rows
                .iter()
                .map(|row| uuid::Uuid::from_bytes(*row.0.as_bytes()))
                .collect(),
            versions_deleted: truncation.versions_deleted,
        }
    }
}

/// The HTTP status a store's refusal answers with: a refusal the caller
/// may retry (a row held by a cross-shard commit, or changed since the
/// last tick) 503; an unknown or unsupported table, or too many ids, 400;
/// a store that is not the authority 409.
pub fn refusal_status(error: &jazz::db::Error) -> u16 {
    use jazz::db::ErrorCode;
    match error.code {
        ErrorCode::Backpressure => 503,
        ErrorCode::Schema | ErrorCode::Query => 400,
        ErrorCode::Protocol => 409,
        _ => 500,
    }
}
