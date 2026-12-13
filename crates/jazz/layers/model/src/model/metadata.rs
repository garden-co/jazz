//! Row provenance returned by the client and the identity used for system writes.

pub const SYSTEM_PRINCIPAL_ID: &str = "jazz:system";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowProvenance {
    pub created_by: String,
    pub created_at: u64,
    pub updated_by: String,
    pub updated_at: u64,
}
