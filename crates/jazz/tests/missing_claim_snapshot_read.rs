//! A serializable read through a policy that compares a claim the session
//! doesn't have, while the rows the policy consults changed since the
//! snapshot.

use std::collections::BTreeMap;

use jazz::db::{Db, DbConfig, DbIdentity, InsertOptions, ReadTier, block_on};
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::{
    CmpOp, ColumnType, OpenTransactionId, PolicyExpr, SchemaBuilder, TableSchemaBuilder,
};

use crate::common::{allow_all_policies, allow_all_writes, compile_schema, session_eq};

/// `docs` are their owner's, or an admin's named in `staff`; the session has
/// no `role`. The comparison is false and leaves its value unused, wherever
/// in the policy it stands.
#[test]
fn a_snapshot_read_works_with_a_claim_the_session_lacks() {
    let alice = AuthorSubject::for_test_bytes([0x41; 16]);
    let own = || session_eq("owner", &["identity", "subject"]);
    let role = || vec!["claims".to_owned(), "role".to_owned()];
    let text = |value: &str| jazz::tools::Value::Text(value.into());
    let equal = PolicyExpr::SessionCmp {
        path: role(),
        op: CmpOp::Eq,
        value: text("admin"),
    };
    let listed = PolicyExpr::SessionInList {
        path: role(),
        values: vec![text("admin"), text("editor")],
    };
    for admin in [equal, listed] {
        let staff = PolicyExpr::Exists {
            table: "staff".into(),
            condition: Box::new(PolicyExpr::And(vec![own(), admin])),
        };
        let table = |name: &str| TableSchemaBuilder::new(name).column("owner", ColumnType::Text);
        let schema =
            compile_schema(
                &SchemaBuilder::new()
                    .table(table("staff").policies(allow_all_policies()))
                    .table(table("docs").policies(
                        allow_all_writes().with_select(PolicyExpr::Or(vec![own(), staff])),
                    ))
                    .build(),
            );
        let db = block_on(Db::open_history_complete(DbConfig::new(
            schema,
            DbIdentity {
                node: NodeUuid::from_bytes([0xee; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )))
        .unwrap();
        block_on(db.set_authority()).unwrap();
        let insert = |table: &str, owner: String| {
            let cells = BTreeMap::from([("owner".to_owned(), Value::String(owner))]);
            block_on(db.insert(table, cells, InsertOptions::default())).unwrap();
        };
        insert("docs", alice.principal_parts().1);
        insert("docs", "bob".to_owned());
        let snapshot = block_on(db.capture_snapshot()).unwrap().global_base.0;
        insert("staff", "bob".to_owned());
        let tx = OpenTransactionId::new();
        block_on(db.begin_serializable_at(tx, snapshot)).unwrap();
        let docs = db.prepare_query(&Query::from("docs")).unwrap();
        let read = block_on(db.tx_ref(tx).all_prepared_at(
            &docs,
            false,
            Some(alice),
            ReadTier::LocalFirst,
        ));
        assert_eq!(read.map(|rows| rows.len()).map_err(|e| e.message), Ok(1));
    }
}
