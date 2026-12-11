//! Admission and semantic size limits for Jazz protocol payloads.
//!
//! These limits protect allocation at the wire boundary. Oversized operations
//! with an already-derived correlation key can be rejected in-band; an
//! oversized shape registration is rejected before key derivation and is
//! therefore fatal to the offending peer link. The core owns this contract.

/// Maximum encoded `WireFrame` bytes accepted before postcard decode.
///
/// Source: twice the 1 MiB scalar-byte payload budget called out by the
/// unbounded-payload issue, leaving room for one legitimate large scalar row and
/// envelope overhead while forcing large batches to split by bytes.
pub const MAX_WIRE_FRAME_BYTES: usize = 2 * 1024 * 1024;

/// Maximum raw wire frames carried by one postcard WebSocket batch.
///
/// Carrier encoders split above this count. It is deliberately the same as
/// the maximum atomic commit-unit cardinality. Channel messages can span
/// multiple batches. This keeps a tiny-frame flood from being retained or
/// staged beyond a bounded cardinality at the WebSocket boundary.
pub const MAX_WIRE_BATCH_FRAMES: usize = MAX_COMMIT_UNIT_VERSIONS;

/// Resource ceiling for one decoded logical message, independent of framing.
///
/// This prevents allocation bombs while allowing normal database payloads to
/// span many physical frames. Deployments may make it configurable later.
pub const MAX_LOGICAL_MESSAGE_BYTES: usize = 256 * 1024 * 1024;

/// The largest message an untrusted session may send: a server joins its
/// split messages only up to its connection's queue budget, and its
/// client refuses a larger commit before sending it.
pub const MAX_UNTRUSTED_MESSAGE_BYTES: usize = 8 * 1024 * 1024;

pub use crate::query::policy_limits::{
    MAX_POLICY_EXPRESSION_DEPTH, MAX_POLICY_EXPRESSION_NODES, PolicyExpressionLimitError,
};

/// Maximum number of row-version records in one commit unit.
///
/// This bounds one atomic validation/storage critical section and the number of
/// authorization decisions charged to one peer turn. It is independent of
/// encoded byte size and physical framing.
const MAX_COMMIT_UNIT_VERSIONS: usize = 4096;

/// Validate raw frame bytes before postcard can allocate from declared lengths.
pub fn validate_wire_frame_len(len: usize) -> Result<(), String> {
    validate_len("wire frame", len, MAX_WIRE_FRAME_BYTES)
}

/// Validate logical (uncompressed or decompressed) sync payload bytes before
/// semantic decoding.
pub fn validate_logical_message_len(len: usize) -> Result<(), String> {
    validate_len("logical message payload", len, MAX_LOGICAL_MESSAGE_BYTES)
}

fn validate_len(label: &str, len: usize, max: usize) -> Result<(), String> {
    if len > max {
        Err(format!("{label} size {len} exceeds max {max}"))
    } else {
        Ok(())
    }
}
