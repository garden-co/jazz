//! The stable string spelling of every public `ErrorCode` and `Reason`.
//!
//! Bindings hand these strings to JavaScript as `error.code` and mutation-error
//! events report them as their `code`, so they are a durable contract: a
//! renamed variant must not change what a TypeScript caller matches on. The
//! sync wire carries a rejection's `Reason` by its string, so those are a
//! wire contract too.

use jazz::db::{Db, DbConfig, DbIdentity, ErrorCode, Reason};
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::query::Query;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

/// Every variant, spelled out. The exhaustive `match` in `pinned` stops this
/// file compiling when a variant is added, so a new code must be pinned here.
const ALL: [ErrorCode; 13] = [
    ErrorCode::Schema,
    ErrorCode::Query,
    ErrorCode::WriteRejected,
    ErrorCode::TransactionConflict,
    ErrorCode::Storage,
    ErrorCode::Protocol,
    ErrorCode::Backpressure,
    ErrorCode::NotObserved,
    ErrorCode::HistoricalReadRequiresServer,
    ErrorCode::UnsupportedStorageCodecs,
    ErrorCode::AuthorityChanged,
    ErrorCode::StoreOpenedWithoutMigrations,
    ErrorCode::Closed,
];

fn pinned(code: ErrorCode) -> &'static str {
    match code {
        ErrorCode::Schema => "schema",
        ErrorCode::Query => "query",
        ErrorCode::WriteRejected => "write_rejected",
        ErrorCode::TransactionConflict => "transaction_conflict",
        ErrorCode::Storage => "storage",
        ErrorCode::Protocol => "protocol",
        ErrorCode::Backpressure => "backpressure",
        ErrorCode::NotObserved => "not_observed",
        ErrorCode::HistoricalReadRequiresServer => "historical_read_requires_server",
        ErrorCode::UnsupportedStorageCodecs => "unsupported_storage_codecs",
        ErrorCode::AuthorityChanged => "authority_changed",
        ErrorCode::StoreOpenedWithoutMigrations => "store_opened_without_migrations",
        ErrorCode::Closed => "closed",
    }
}

/// Contract: `closed` is a local code. A refusal a closing database sends a
/// peer crosses the sync wire as `storage`, byte for byte as before the code
/// existed, so a peer that predates it still decodes the message (the wire
/// carries `ErrorCode` by its postcard variant index).
///
/// ```text
/// server (closing) ──Refused { code: closed }──► wire bytes == Refused { code: storage }
///                                                └── decoded by any peer as storage
/// ```
#[test]
fn a_closed_refusal_crosses_the_sync_wire_as_storage() {
    let refused = |code| jazz::db::SyncMessage::Refused {
        id: 7,
        code,
        message: "database is closing or closed".to_owned(),
    };
    let closed = postcard::to_allocvec(&refused(ErrorCode::Closed)).unwrap();
    assert_eq!(
        closed,
        postcard::to_allocvec(&refused(ErrorCode::Storage)).unwrap()
    );
    // The literal bytes: `Refused`'s variant index (10), id 7, `Storage`'s
    // index (4), then the message's length and bytes. A peer of any version
    // decodes exactly these.
    let message = b"database is closing or closed";
    let mut expected = vec![10, 7, 4, message.len() as u8];
    expected.extend_from_slice(message);
    assert_eq!(closed, expected);
    match postcard::from_bytes(&closed).unwrap() {
        jazz::db::SyncMessage::Refused { code, .. } => assert_eq!(code, ErrorCode::Storage),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// Contract: each `ErrorCode` has exactly the pinned snake_case string, and no
/// two codes share one. Pure table check: there is no actor, only the
/// published vocabulary a TypeScript caller classifies errors by.
#[test]
fn every_error_code_has_its_pinned_stable_string() {
    let mut seen = std::collections::BTreeSet::new();
    for code in ALL {
        assert_eq!(code.as_str(), pinned(code), "{code:?}");
        assert!(
            seen.insert(code.as_str()),
            "duplicate code string for {code:?}"
        );
    }
}

fn pinned_reason(reason: Reason) -> &'static str {
    match reason {
        Reason::AuthorizationDenied => "authorization_denied",
        Reason::ClientClockTooFarAhead => "client_clock_too_far_ahead",
        Reason::SerializationConflict => "serialization_conflict",
        Reason::RowAlreadyDeleted => "row_already_deleted",
        Reason::RowAlreadyExists => "row_already_exists",
        Reason::RowNotDeleted => "row_not_deleted",
        Reason::MissingRequired => "missing_required",
        Reason::BranchMove => "branch_move",
        Reason::MissingChunks => "missing_chunks",
        Reason::PredecessorRejected => "predecessor_rejected",
        Reason::SchemaVersionNotDeployed => "schema_version_not_deployed",
        Reason::IdentityMismatch => "identity_mismatch",
        Reason::IndexServerOnly => "index_server_only",
        Reason::IndexSearchUnsupportedUpstream => "index_search_unsupported_upstream",
        Reason::IndexBuilding => "index_building",
        Reason::VectorSearchUnbounded => "vector_search_unbounded",
        Reason::VectorCandidatesOverCap => "vector_candidates_over_cap",
        Reason::IndexDeclarationMismatch => "index_declaration_mismatch",
        Reason::SearchQueryTooLong => "search_query_too_long",
        Reason::SearchTooBroad => "search_too_broad",
        Reason::SchemaVersionUnsupported => "schema_version_unsupported",
        Reason::KeyPending => "key-pending",
        Reason::SpacePending => "space-pending",
        Reason::EncryptedTextMergeUnsupported => "encrypted-text-merge-unsupported",
        Reason::MergePending => "merge-pending",
        Reason::UnsupportedMergeFunction => "unsupported_merge_function",
        Reason::NoSuchPending => "no-such-pending",
        Reason::AlreadyResolved => "already-resolved",
        Reason::StaleInputs => "stale-inputs",
        Reason::Malformed => "malformed",
        Reason::BaseTruncated => "base_truncated",
        Reason::RowErased => "row_erased",
        Reason::OutcomeUnknown => "outcome_unknown",
    }
}

/// Contract: each `Reason` has exactly the pinned snake_case string, no two
/// share one, and the name reads back as the reason. A name this build does
/// not know (a newer peer's reason) reads as no reason at all.
#[test]
fn every_reason_has_its_pinned_stable_string() {
    let mut seen = std::collections::BTreeSet::new();
    for reason in Reason::ALL {
        assert_eq!(reason.as_str(), pinned_reason(reason), "{reason:?}");
        assert_eq!(Reason::from_name(reason.as_str()), Some(reason));
        assert_eq!(
            serde_json::to_value(reason).unwrap(),
            reason.as_str(),
            "serde spells {reason:?} by its stable name"
        );
        assert!(
            seen.insert(reason.as_str()),
            "duplicate reason string for {reason:?}"
        );
    }
    assert_eq!(Reason::from_name("a_reason_from_a_newer_peer"), None);
}

/// Contract: the message prefixes of policy and clock-skew rejections are
/// their reasons' names, so the text earlier bindings matched is unchanged.
#[test]
fn rejection_message_prefixes_are_reason_names() {
    assert_eq!(
        jazz::db::AUTHORIZATION_DENIED,
        Reason::AuthorizationDenied.as_str()
    );
    assert_eq!(
        jazz::db::CLIENT_CLOCK_TOO_FAR_AHEAD,
        Reason::ClientClockTooFarAhead.as_str()
    );
}

/// Contract: a real error from the public API carries a code whose stable
/// string is independent of the unchanged human-readable `Display` text.
///
/// ```text
/// alice ──prepare_query(missing table)──► Db ──✗── Error { code, message }
///                                                  ├── code.as_str() == "query"
///                                                  └── to_string() == "Query: unknown table missing"
/// ```
#[test]
fn a_public_api_error_keeps_its_display_text_and_exposes_the_stable_code() {
    let schema = JazzSchema::new(
        &SchemaBuilder::new()
            .table(TableSchemaBuilder::new("todos").column("title", ColumnType::Text))
            .build(),
    )
    .expect("public schema compiles");
    let alice = jazz::db::block_on(Db::open(DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([0x11; 16]),
            author: AuthorSubject::for_test_bytes([0xa1; 16]),
        },
    )))
    .expect("alice opens a database");

    let error = alice
        .prepare_query(&Query::from("missing"))
        .expect_err("querying an undeclared table fails");

    assert_eq!(error.code, ErrorCode::Query);
    assert_eq!(error.code.as_str(), "query");
    assert_eq!(error.reason, None, "a query error has no finer reason");
    assert_eq!(
        error.to_string(),
        "Query: unknown table missing",
        "the binding-visible message is unchanged by the stable code"
    );
}

/// Contract: builds recognise the same 33 refusal reasons, including the
/// names an encrypting client reports and the resolution refusals (E2EE
/// R20).
#[test]
fn every_build_recognises_encryption_refusals() {
    assert_eq!(Reason::ALL.len(), 33);
    for (name, reason) in [
        ("no-such-pending", Reason::NoSuchPending),
        ("already-resolved", Reason::AlreadyResolved),
        ("stale-inputs", Reason::StaleInputs),
        ("malformed", Reason::Malformed),
    ] {
        assert_eq!(Reason::from_name(name), Some(reason));
    }
    assert_eq!(Reason::from_name("key-pending"), Some(Reason::KeyPending));
    assert_eq!(
        Reason::from_name("space-pending"),
        Some(Reason::SpacePending)
    );
    assert_eq!(
        Reason::from_name("encrypted-text-merge-unsupported"),
        Some(Reason::EncryptedTextMergeUnsupported)
    );
    assert_eq!(
        Reason::from_name("merge-pending"),
        Some(Reason::MergePending)
    );
}
