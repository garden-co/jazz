//! A client's ledger read is answered by the authority at a position and
//! then read from the client's own store at that cut. It is the authority's
//! only while that store still holds what the answer lists: a row the
//! store dropped since the answer arrived (another answer's listing
//! evicting it, lost access), or one a version past the answer took out
//! of the result, makes the read the replica's, not the authority's.

use crate::common::{allow_all_policies, compile_schema};

use std::cell::Cell;
use std::collections::BTreeMap;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use jazz::db::{
    Db, DbConfig, DbIdentity, ReadOpts, ReadTier, RemoteLinkHint, SyncMessage, Transport, block_on,
    duplex,
};
use jazz::e2ee::LedgerRead;
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};
use jazz::wire::TransportError;

const CORE: u8 = 0xc0;
const ALICE: u8 = 0xa0;

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([ALICE; 16])
}

fn open(node: u8, author: AuthorSubject) -> Db {
    let notes = TableSchemaBuilder::new("notes")
        .column("body", ColumnType::Text)
        .policies(allow_all_policies());
    block_on(Db::open(
        DbConfig::new(
            compile_schema(&SchemaBuilder::new().table(notes).build()),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author,
            },
        )
        .with_clock(|| jazz::db::shard::HLC_EPOCH_MS),
    ))
    .unwrap()
}

fn body(text: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("body".to_owned(), Value::String(text.to_owned()))])
}

/// Alice's end of her link to the core: delivers nothing the core sent
/// while `held`.
struct Hold {
    inner: Box<dyn Transport>,
    held: Rc<Cell<bool>>,
}

impl Transport for Hold {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        if self.held.get() {
            return None;
        }
        self.inner.try_recv()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        self.inner.features()
    }

    fn features_known(&self) -> bool {
        self.inner.features_known()
    }
}

/// The authority, and alice connected to it directly, holding the note
/// `body = "x"` from a first ledger read of it.
struct Net {
    core: Db,
    alice: Db,
    held: Rc<Cell<bool>>,
    note: RowUuid,
    _link: jazz::db::Upstream,
}

impl Net {
    fn new(strict: bool) -> Self {
        let core = open(CORE, AuthorSubject::SYSTEM);
        block_on(core.set_authority()).unwrap();
        let alice_db = open(ALICE, alice());
        let held = Rc::new(Cell::new(false));
        let (client_side, server_side) = duplex();
        let link = block_on(alice_db.connect_upstream(Box::new(Hold {
            inner: client_side,
            held: Rc::clone(&held),
        })));
        block_on(core.accept_subscriber(server_side, alice())).unwrap();
        block_on(alice_db.set_remote_link_hint(RemoteLinkHint::Live));
        let note = block_on(core.insert("notes", body("x"), Default::default()))
            .unwrap()
            .row_uuid();
        let net = Self {
            core,
            alice: alice_db,
            held,
            note,
            _link: link,
        };
        net.pump();
        let (first, _) = net.read_after(strict, |_| {});
        assert_eq!(first.rows.len(), 1, "alice holds the note");
        net.pump();
        net
    }

    fn pump(&self) {
        for _ in 0..3 {
            block_on(self.alice.tick()).unwrap();
            block_on(self.core.tick()).unwrap();
        }
        block_on(self.alice.tick()).unwrap();
    }

    /// Alice ledger-reads `body = "x"` (strict, or best-effort). The core
    /// answers; while the answer waits in alice's inbox, `meanwhile` runs
    /// (it may tick the core, and alice, whose inbox stays held). Alice
    /// then takes everything held in one tick, and her read completes.
    /// Returns her answer, and whether `meanwhile` left alice holding no
    /// note at all in her store.
    fn read_after(
        &self,
        strict: bool,
        meanwhile: impl FnOnce(&mut Context<'_>),
    ) -> (LedgerRead, bool) {
        let open = OpenTransactionId::new();
        block_on(self.alice.begin_serializable(open)).unwrap();
        let query = Query::from("notes").filter(eq(col("body"), lit("x")));
        let prepared = self.alice.prepare_query(&query).unwrap();
        let tx = self.alice.tx_ref(open);
        let mut read = pin!(async {
            if strict {
                tx.ledger_read_from_authority(&prepared).await
            } else {
                tx.ledger_read(&prepared).await
            }
        });
        let mut cx = Context::from_waker(Waker::noop());
        assert!(read.as_mut().poll(&mut cx).is_pending());
        self.held.set(true);
        // Alice asks; the core answers, and the answer waits.
        block_on(self.alice.tick()).unwrap();
        block_on(self.core.tick()).unwrap();
        meanwhile(&mut cx);
        self.held.set(false);
        let mut answer = None;
        for _ in 0..20 {
            if let Poll::Ready(result) = read.as_mut().poll(&mut cx) {
                answer = Some(result.unwrap());
                break;
            }
            block_on(self.alice.tick()).unwrap();
        }
        self.alice.abandon_transaction_handle(open).unwrap();
        let all = self.alice.prepare_query(&Query::from("notes")).unwrap();
        let local = ReadOpts::for_read_tier(ReadTier::LocalOnly);
        let gone = block_on(self.alice.all(&all, local)).unwrap().is_empty();
        (answer.expect("alice's read completes"), gone)
    }
}

/// Contract: the core deletes the note (2) after answering alice's read at
/// 1 with it. Alice learns of the deletion only through another Remote
/// read of hers, answered at 2 without the note, whose listing evicts it:
/// no version of it is left in her store. She takes both answers in one
/// tick; her read at 1 lacks the note the answer lists, and is not the
/// authority's.
///
/// ```text
/// alice ──ledger read──► core: Settled{1, [note]} (held)
/// core deletes the note (2); alice's other read: Settled{2, []} (held)
/// alice takes both: the note leaves her store; her read: not authority
/// ```
#[test]
fn a_row_another_answer_dropped_after_the_answer_is_not_the_authoritys() {
    for strict in [false, true] {
        let net = Net::new(strict);
        let all = postcard::to_allocvec(&Query::from("notes")).unwrap();
        let mut other = pin!(net.alice.all_serialized_query(
            &all,
            ReadOpts::for_read_tier(ReadTier::Remote),
            None,
            None,
            None,
        ));
        let (answer, gone) = net.read_after(strict, |cx| {
            block_on(net.core.delete("notes", net.note, Default::default())).unwrap();
            block_on(net.core.tick()).unwrap();
            assert!(other.as_mut().poll(cx).is_pending());
            block_on(net.alice.tick()).unwrap();
            block_on(net.core.tick()).unwrap();
        });
        assert!(gone, "strict={strict}: the other answer evicted the note");
        assert!(!answer.authority, "strict={strict}");
    }
}

/// Contract: a newer version is no removal. The core renames the note out
/// of the filter (2), and alice's other read brings her that version, the
/// one she held kept as history. Her read at 1 lists the note, as the
/// answer does, and is the authority's.
#[test]
fn a_newer_version_after_the_answer_leaves_the_read_at_its_cut_the_authoritys() {
    for strict in [false, true] {
        let net = Net::new(strict);
        let all = postcard::to_allocvec(&Query::from("notes")).unwrap();
        let mut other = pin!(net.alice.all_serialized_query(
            &all,
            ReadOpts::for_read_tier(ReadTier::Remote),
            None,
            None,
            None,
        ));
        let (answer, _) = net.read_after(strict, |cx| {
            block_on(
                net.core
                    .update("notes", net.note, body("y"), Default::default()),
            )
            .unwrap();
            block_on(net.core.tick()).unwrap();
            assert!(other.as_mut().poll(cx).is_pending());
            block_on(net.alice.tick()).unwrap();
            block_on(net.core.tick()).unwrap();
        });
        assert!(answer.authority, "strict={strict}");
        assert_eq!(answer.rows.len(), 1, "strict={strict}");
    }
}

/// Contract: a row alice moved out of the filter after the answer stays in
/// her read at its cut, or the read is not the authority's. She renames the
/// note herself, outside the transaction: accepted by the core, or still
/// pending.
#[test]
fn a_row_alice_moved_after_the_answer_is_listed_or_not_the_authoritys() {
    for strict in [false, true] {
        for accepted in [false, true] {
            let net = Net::new(strict);
            let (answer, _) = net.read_after(strict, |_| {
                block_on(
                    net.alice
                        .update("notes", net.note, body("y"), Default::default()),
                )
                .unwrap();
                if accepted {
                    block_on(net.alice.tick()).unwrap();
                    block_on(net.core.tick()).unwrap();
                }
            });
            assert!(
                !answer.authority || answer.rows.len() == 1,
                "strict={strict} accepted={accepted}: authority={} rows={}",
                answer.authority,
                answer.rows.len()
            );
        }
    }
}

/// Contract: a row alice drops because the answer itself no longer lists
/// it is the answer's doing: she held a note the core has deleted since,
/// and the core's answer, without it, drops it. Her read lists what the
/// answer lists, nothing, and is the authority's.
#[test]
fn a_row_the_answer_itself_dropped_leaves_it_the_authoritys() {
    for strict in [false, true] {
        let net = Net::new(strict);
        block_on(net.core.delete("notes", net.note, Default::default())).unwrap();
        block_on(net.core.tick()).unwrap();
        let (answer, gone) = net.read_after(strict, |_| {});
        assert!(gone, "strict={strict}: the answer evicted the note");
        assert!(answer.authority, "strict={strict}");
        assert!(answer.rows.is_empty(), "strict={strict}");
    }
}

/// Contract: the core edits the note (2) and then truncates its history
/// (3: a new version, keeping 2 and deleting every older one) after
/// answering alice's read at 1. Alice's other read brings her the new
/// version and the floor, and she drops the versions below it: she holds
/// none of the note as of 1. Her read at 1 lacks the note the answer
/// lists, and is not the authority's.
#[test]
fn a_version_a_history_floor_dropped_after_the_answer_is_not_the_authoritys() {
    for strict in [false, true] {
        let net = Net::new(strict);
        let all = postcard::to_allocvec(&Query::from("notes")).unwrap();
        let mut other = pin!(net.alice.all_serialized_query(
            &all,
            ReadOpts::for_read_tier(ReadTier::Remote),
            None,
            None,
            None,
        ));
        let (answer, _) = net.read_after(strict, |cx| {
            block_on(
                net.core
                    .update("notes", net.note, body("x"), Default::default()),
            )
            .unwrap();
            block_on(net.core.tick()).unwrap();
            block_on(net.core.truncate_history("notes", &[net.note])).unwrap();
            block_on(net.core.tick()).unwrap();
            assert!(other.as_mut().poll(cx).is_pending());
            block_on(net.alice.tick()).unwrap();
            block_on(net.core.tick()).unwrap();
        });
        assert!(
            !answer.authority || answer.rows.len() == 1,
            "strict={strict}: authority={} rows={}",
            answer.authority,
            answer.rows.len()
        );
    }
}
