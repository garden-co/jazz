//! What a store serves a session is checked with the claims that session
//! was accepted with, not those its login was last bound to
//! (`Db::set_identity_claims`).

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use jazz::db::{
    Acting, Db, DbConfig, DbIdentity, InsertOptions, ReadOpts, SubscriptionEvent, SyncMessage,
    Transport, TransportError, WireOp, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TableSchemaBuilder};

use crate::common::duplex_transport::duplex;
use crate::common::{compile_schema, read_and_allow_all_writes, session_eq};

fn row() -> RowUuid {
    RowUuid::from_bytes([1; 16])
}

/// Docs, read by `read` and written by anyone.
fn open(node: u8, author: AuthorSubject, read: PolicyExpr) -> Db {
    let schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("docs")
                .column("team", ColumnType::Text)
                .column("body", ColumnType::Text)
                .policies(read_and_allow_all_writes(read)),
        )
        .build();
    block_on(Db::open(DbConfig::new(
        compile_schema(&schema),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )))
    .unwrap()
}

/// An authority whose docs are read by the sessions whose team they name.
fn authority() -> Db {
    let read = session_eq("team", &["claims", "team"]);
    let server = open(0, AuthorSubject::SYSTEM, read);
    block_on(server.set_authority()).unwrap();
    server
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x61; 16])
}

fn team(name: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([(
        jazz::query::provider_claim_key("team"),
        Value::String(name.to_owned()),
    )])
}

fn insert(db: &Db, body: &str) {
    block_on(db.insert(
        "docs",
        BTreeMap::from([
            ("team".to_owned(), Value::String("work".to_owned())),
            ("body".to_owned(), Value::String(body.to_owned())),
        ]),
        InsertOptions {
            row_id: Some(row()),
            ..Default::default()
        },
    ))
    .unwrap();
}

/// ```text
/// a live query read with {team: work} ◄── a text edit, while alice is bound to {team: home}
/// ──► the updated row carries the edit as splices
/// ```
#[test]
fn a_live_query_with_its_own_claims_takes_edits_as_splices() {
    let server = authority();
    insert(&server, "hello world");
    let docs = server.prepare_query(&Query::from("docs")).unwrap();
    let docs = docs.with_identity_claims(alice(), team("work"));
    let opts = ReadOpts::default().with_splices(["body"]);
    let mut live = block_on(server.subscribe_for_identity(&docs, opts, alice())).unwrap();
    while live.try_next_event().is_some() {}
    block_on(server.set_identity_claims(alice(), team("home")));

    block_on(server.append_value("docs", row(), "body", b"!".to_vec())).unwrap();
    block_on(server.tick()).unwrap();
    let mut edits = Vec::new();
    while let Some(event) = live.try_next_event() {
        if let SubscriptionEvent::Delta { updated, .. } = event {
            edits.extend(updated.into_iter().map(|row| row.splices));
        }
    }
    assert_eq!(edits.len(), 1, "one update");
    let columns: Vec<_> = edits[0].iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(columns, ["body"], "it carries the edit");
}

type Queue = Rc<RefCell<VecDeque<SyncMessage>>>;

/// One end of a link that keeps the ops of the last commit it sent.
struct Uploads {
    out: Queue,
    inbound: Queue,
    last: Rc<RefCell<Vec<WireOp>>>,
}

impl Transport for Uploads {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if let SyncMessage::Commit { ops, .. } = &message {
            *self.last.borrow_mut() = ops.clone();
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

/// ```text
/// alice {team: work} uploads an edit of a large text as a delta over the version she reads
/// ──► checked as a part with {team: work}, while alice is bound to {team: home}: it passes
/// ```
#[test]
fn a_part_with_its_own_claims_may_edit_the_version_its_session_reads() {
    let server = authority();
    let work = open(1, alice(), PolicyExpr::True);
    let (up, down) = (Queue::default(), Queue::default());
    let last = Rc::default();
    let _upstream = block_on(work.connect_upstream(Box::new(Uploads {
        out: Rc::clone(&up),
        inbound: Rc::clone(&down),
        last: Rc::clone(&last),
    })));
    let served = Box::new(Uploads {
        out: down,
        inbound: up,
        last: Rc::default(),
    });
    block_on(server.accept_subscriber_with_claims(served, alice(), Some(team("work")))).unwrap();
    let docs = work.prepare_query(&Query::from("docs")).unwrap();
    let _live = block_on(work.subscribe(&docs, ReadOpts::default())).unwrap();
    let pump = || {
        for _ in 0..6 {
            block_on(work.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        block_on(work.tick()).unwrap();
    };
    pump();
    let body: String = (0..60_000).map(|n| format!("{n} ")).collect();
    insert(&work, &body);
    pump();
    for edit in [b"a", b"b"] {
        block_on(work.append_value("docs", row(), "body", edit.to_vec())).unwrap();
        block_on(work.tick()).unwrap();
        if edit == b"a" {
            pump();
        }
    }
    let ops = last.borrow().clone();
    assert!(
        ops.iter().any(|op| !op.deltas.is_empty()),
        "the edit is uploaded as a delta"
    );

    block_on(server.set_identity_claims(alice(), team("home")));
    let check = |claims| {
        let id = ([7; 16], 1);
        block_on(server.check_part(alice(), Some(claims), Acting::Own, id, ops.clone()))
    };
    check(team("work")).expect("its session reads the version it edits");
    check(team("home")).expect_err("a session of another team doesn't");
}

/// A login's open sessions all have claims of their own, or none has:
/// once the ones it has are closed, it may be served the other way.
#[test]
fn a_login_is_not_served_with_and_without_claims_at_once() {
    let server = authority();
    let accept = |who, claims| {
        let (_, transport) = duplex();
        block_on(server.accept_subscriber_with_claims(transport, who, claims))
    };
    let bob = AuthorSubject::for_test_bytes([0x62; 16]);
    let with = accept(alice(), Some(team("work"))).unwrap();
    accept(alice(), None).expect_err("without claims beside one with");
    accept(alice(), Some(team("home"))).expect("another with claims");
    accept(bob, None).expect("another login without");
    accept(bob, None).expect("and again");
    accept(bob, Some(team("work"))).expect_err("with claims beside ones without");

    let carol = AuthorSubject::for_test_bytes([0x63; 16]);
    let first = accept(carol, None).unwrap();
    server.disconnect_subscriber(first);
    accept(carol, Some(team("work"))).expect("the one without is closed");
    server.disconnect_subscriber(with);
}
