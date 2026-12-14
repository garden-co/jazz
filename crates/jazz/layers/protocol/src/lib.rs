#![warn(missing_docs)]
#![allow(
    clippy::clone_on_copy,
    clippy::collapsible_if,
    clippy::enum_variant_names,
    clippy::for_kv_map,
    clippy::large_enum_variant,
    clippy::manual_unwrap_or,
    clippy::manual_unwrap_or_default,
    clippy::needless_borrow,
    clippy::too_many_arguments,
    clippy::type_complexity,
    async_fn_in_trait
)]

//! Jazz transport frames, protocol admission limits and shared schema types.

use jazz_model::{model, query, schema};
use jazz_types::{ids, postcard_exact};

/// Shared schema, migration, read-view, permission and encryption-stage types.
pub mod protocol;
/// Protocol admission and semantic size limits.
pub mod protocol_limits;
/// Thin client requests and responses.
pub mod thin;
/// Versioned transport frames around the semantic sync protocol.
pub mod wire;
