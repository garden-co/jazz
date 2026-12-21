//! What a policy denial's message tells the writer. The message reaches the
//! writer's client (a rejection's `detail`), so every path names the table
//! the write names and the operation and check that refused it, and
//! nothing more: no policy clause, no value a clause compares with, no
//! table a clause reads. A refused delete reads the same whether or not
//! the row exists.

use crate::common;

use std::collections::BTreeMap;

use jazz::db::{
    Db, DbConfig, DbIdentity, DeleteOptions, Error, InsertOptions, RestoreOptions, UpdateOptions,
    UpsertOptions, WriteIdentity, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    CmpOp, ColumnType, PolicyExpr, PolicyValue, SchemaBuilder, TablePolicies, TableSchemaBuilder,
};

use common::{compile_schema, exists, session_eq};

const SUB: [&str; 2] = ["claims", "sub"];

/// A value only the policy holds: no message may repeat it.
const SECRET: &str = "zebra-42";

/// `code = SECRET`.
fn code_is_secret() -> PolicyExpr {
    PolicyExpr::Cmp {
        column: "code".to_owned(),
        op: CmpOp::Eq,
        value: PolicyValue::Literal(jazz::tools::Value::Text(SECRET.into())),
    }
}

/// `cards` lets a session insert, update and delete only rows whose `code`
/// is [`SECRET`] and whose owner is listed in `wardens`, a table it reads
/// but the writer never names.
fn schema() -> JazzSchema {
    let guarded = PolicyExpr::and(vec![
        code_is_secret(),
        exists("wardens", vec![session_eq("user_id", &SUB)]),
    ]);
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("wardens")
                    .column("user_id", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::True)),
            )
            .table(
                TableSchemaBuilder::new("cards")
                    .column("code", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::True)
                            .with_insert(guarded.clone())
                            .with_update(Some(guarded.clone()), guarded.clone())
                            .with_delete(guarded),
                    ),
            )
            .table(
                // Updates only keep `code`: the WITH CHECK side refuses.
                TableSchemaBuilder::new("labels")
                    .column("code", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::True)
                            .with_update(Some(PolicyExpr::True), code_is_secret())
                            .with_delete(PolicyExpr::True),
                    ),
            )
            .build(),
    )
}

fn open() -> Db {
    let config = DbConfig::new(
        schema(),
        DbIdentity {
            node: NodeUuid::from_bytes([0; 16]),
            author: AuthorSubject::SYSTEM,
        },
    );
    block_on(Db::open_history_complete(config)).unwrap()
}

fn id(n: u8) -> RowUuid {
    RowUuid::from_bytes([0xd0, n, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1])
}

fn code(value: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("code".to_owned(), Value::String(value.to_owned()))])
}

fn seed(db: &Db, table: &str, row: RowUuid) {
    block_on(db.insert(
        table,
        code(SECRET),
        InsertOptions {
            row_id: Some(row),
            identity: WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
}

/// `mallory`, who is no warden.
fn mallory(db: &Db) -> WriteIdentity {
    let author = AuthorSubject::for_test_bytes([0x6d; 16]);
    block_on(db.set_identity_claims(
        author,
        BTreeMap::from([(
            jazz::query::provider_claim_key("sub"),
            Value::String("mallory".to_owned()),
        )]),
    ));
    WriteIdentity::session(author, Default::default())
}

/// The denial's message, checked to be one and to keep within what the
/// writer may know.
fn denial(result: Result<impl Sized, Error>) -> String {
    let Err(error) = result else {
        panic!("expected a denial");
    };
    assert!(error.is_authorization_denied(), "{}", error.message);
    for hidden in [SECRET, "wardens", "user_id", "claims", "mallory"] {
        assert!(
            !error.message.contains(hidden),
            "the message names `{hidden}`: {}",
            error.message
        );
    }
    error.message
}

/// Each refused write names its table, operation and check:
///
/// ```text
/// mallory ──insert / update / upsert / delete / restore──► cards, labels
///                                    │
///                       policy ──✗── "<OP> policy (<check>) denied … in `cards`"
/// ```
#[test]
fn every_denial_names_the_table_and_the_operation_and_nothing_more() {
    let db = open();
    seed(&db, "cards", id(1));
    seed(&db, "labels", id(2));
    let mallory = mallory(&db);

    let insert = denial(block_on(db.insert(
        "cards",
        code(SECRET),
        InsertOptions {
            identity: mallory.clone(),
            ..Default::default()
        },
    )));
    assert_eq!(
        insert,
        "authorization_denied: INSERT policy denied the new row in `cards`"
    );

    let using = denial(block_on(db.update(
        "cards",
        id(1),
        code(SECRET),
        UpdateOptions {
            identity: mallory.clone(),
            ..Default::default()
        },
    )));
    assert_eq!(
        using,
        "authorization_denied: UPDATE policy (USING) denied the target row in `cards`"
    );

    let with_check = denial(block_on(db.update(
        "labels",
        id(2),
        code("other"),
        UpdateOptions {
            identity: mallory.clone(),
            ..Default::default()
        },
    )));
    assert_eq!(
        with_check,
        "authorization_denied: UPDATE policy (WITH CHECK) denied the new row in `labels`"
    );

    let upsert = denial(block_on(db.upsert(
        "labels",
        id(2),
        code("other"),
        UpsertOptions {
            identity: mallory.clone(),
            ..Default::default()
        },
    )));
    assert_eq!(
        upsert,
        "authorization_denied: UPSERT policy (WITH CHECK) denied the new row in `labels`"
    );

    let delete = denial(block_on(db.delete(
        "cards",
        id(1),
        DeleteOptions {
            identity: mallory.clone(),
            ..Default::default()
        },
    )));
    assert_eq!(
        delete,
        "authorization_denied: DELETE policy denied the target row in `cards`, or it does not exist"
    );
}

/// A delete the policy refuses and a delete of a row that never existed
/// read alike: the message reveals neither.
#[test]
fn a_refused_delete_reads_like_one_of_a_missing_row() {
    let db = open();
    seed(&db, "cards", id(3));
    let mallory = mallory(&db);
    let delete = |row| {
        denial(block_on(db.delete(
            "cards",
            row,
            DeleteOptions {
                identity: mallory.clone(),
                ..Default::default()
            },
        )))
    };
    assert_eq!(delete(id(3)), delete(id(4)));
}

/// A restore writes a deleted row back, so the UPDATE policy decides it;
/// the message says it was the restore that was refused.
#[test]
fn a_refused_restore_names_the_table() {
    let db = open();
    seed(&db, "cards", id(5));
    block_on(db.delete("cards", id(5), DeleteOptions::default())).unwrap();
    let mallory = mallory(&db);
    let restore = denial(block_on(db.restore(
        "cards",
        id(5),
        None,
        RestoreOptions {
            identity: mallory,
            ..Default::default()
        },
    )));
    assert_eq!(
        restore,
        "authorization_denied: RESTORE policy denied the restored row in `cards`"
    );
}
