//! Jazz's database: the thread-affine `Db` facade over SQLite.
//!
//! Schema, query and policy types are Jazz's own (`jazz-model`); storage,
//! query execution, policies and subscription invalidation are SQLite.
//!
//! Model (alpha.60 linear history): one current table per Jazz table plus a
//! `__h` table of superseded images, a global commit `seq`, soft deletes.
//! Queries and policies compile to SQL; `Exists` policies are correlated
//! `EXISTS`, `Inherits` unrolls to its depth bound, relation `Gather` is
//! `WITH RECURSIVE`. Subscriptions re-run on commits that touch one of their
//! dependency tables and diff the result. The `jazz` crate re-exports this
//! crate's modules (`jazz::db`, `jazz::result_tree`).

// Sync and fan-out bookkeeping keys maps by (table, row, branch) tuples;
// naming each nesting would not make them clearer.
#![allow(clippy::type_complexity)]
#![deny(clippy::await_holding_refcell_ref)]

// The layers below, under the paths this crate's code uses.
use jazz_model::{query, schema, tx};
use jazz_protocol::{protocol, wire};
use jazz_types::{ids, local_executor, object, records};

/// The public schema and policy vocabulary.
mod tools {
    pub use jazz_model::model::json_schema::CompiledSchema;
    pub use jazz_model::model::public_schema::{
        CmpOp, ColumnType, HistoryPolicy, Operation, PolicyExpr, PolicyValue, TablePolicies, Value,
        json_schema_failure,
    };
    pub use jazz_model::model::transaction::OpenTransactionId;
}

pub mod binding_args;
pub mod binding_codec;
pub mod binding_host;
pub mod catalogue;
pub mod chunk_store;
pub(crate) mod commit_seq;
pub mod compile;
pub mod db;
#[cfg(feature = "durable-object-limits")]
mod durable_object_limits;
#[cfg(feature = "e2ee-client")]
pub mod e2ee;
// The shared database paths compile against the hook contract in either build.
#[cfg(not(feature = "e2ee-client"))]
#[allow(dead_code)]
mod e2ee;
pub mod format;
pub mod host;
pub(crate) mod ix;
pub(crate) mod large;
pub mod link;
pub(crate) mod merge;
pub mod names;
pub mod options;
pub(crate) mod schema_objects;
pub mod slow;
#[cfg(feature = "sql-trace")]
mod sql_trace;
pub mod storage;
pub mod thin_transactions;
pub mod values;

#[cfg(feature = "testing")]
pub use db::derived_binds_for_test;
#[cfg(feature = "testing")]
pub use db::sync::{decode_session_read_cells_for_test, pruned_txs_lookups_for_test};
/// Lower this thread's vector candidate cap (SPEC 20.5), for a test.
#[cfg(any(test, feature = "testing"))]
pub use ix::set_vector_cap_for_test;
/// Implement text and vector indexes with tiny test kinds on this thread
/// (see `ix::test_kind`).
#[cfg(any(test, feature = "testing"))]
pub use ix::test_kind::use_test_kinds;
/// Lower this thread's text search postings cap (SPEC 20.12), for a test.
#[cfg(any(test, feature = "testing"))]
pub use ix::text::set_postings_cap_for_test;
#[cfg(feature = "testing")]
pub use large::{cell_ranges_for_test, full_materializations_for_test};

/// Structured read results.
pub mod result_tree {
    use std::collections::BTreeMap;

    use crate::values::CurrentRow;

    /// A structured read result.
    #[derive(Clone, Debug, PartialEq)]
    pub struct ResultTree {
        /// Root rows in query order.
        pub roots: Vec<ResultNode>,
    }

    /// One row and its named relation arrays.
    #[derive(Clone, Debug, PartialEq)]
    pub struct ResultNode {
        /// Projected row.
        pub row: CurrentRow,
        /// Named relation outputs.
        pub relations: BTreeMap<String, ResultRelation>,
    }

    /// One named relation output.
    #[derive(Clone, Debug, PartialEq)]
    pub enum ResultRelation {
        /// Ordered child rows.
        Array(Vec<ResultNode>),
        /// Explicit null.
        Null,
        /// Unresolvable target.
        Hole,
    }
}
