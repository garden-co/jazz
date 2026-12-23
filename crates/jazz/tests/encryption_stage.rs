//! The encryption stage (`SyncMessage::EncryptionStage`, encoding
//! `encryption-stage-v1`; `8_sync_protocol.md`, Encryption stage).

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, SyncMessage, Transport, TransportError, Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::protocol::{EarlierEncryptionStage, EncryptionStage, EncryptionStages};
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};
use jazz::wire::{FEATURE_ENCRYPTION_STAGE, WireFeatures, current_wire_features};

use common::{allow_all_policies, compile_schema};

/// Pin `encryption-stage-v1` inside its sync message (tag 24): each
/// variant's postcard bytes, then the stages it was lowered from, and that
/// they decode back.
#[test]
fn encryption_stage_v1_bytes() {
    let cases: [(EncryptionStages, &[u8]); 4] = [
        (EncryptionStage::Accept.into(), &[0x18, 0x00, 0x00]),
        (
            EncryptionStage::UnpublishedOnly { from: 300 }.into(),
            &[0x18, 0x01, 0xac, 0x02, 0x00],
        ),
        (
            EncryptionStage::Refuse {
                unpublished_from: 7,
                from: u64::MAX,
            }
            .into(),
            &[
                0x18, 0x02, 0x07, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 0x00,
            ],
        ),
        // `accept` after `refuse` (from 7 and 9) was lowered at 12, and
        // `unpublished-only` (from 20) lowered at 300.
        (
            EncryptionStages {
                current: EncryptionStage::Accept,
                earlier: vec![
                    EarlierEncryptionStage {
                        stage: EncryptionStage::Refuse {
                            unpublished_from: 7,
                            from: 9,
                        },
                        through: 12,
                    },
                    EarlierEncryptionStage {
                        stage: EncryptionStage::UnpublishedOnly { from: 20 },
                        through: 300,
                    },
                ],
            },
            &[
                0x18, 0x00, 0x02, 0x02, 0x07, 0x09, 0x0c, 0x01, 0x14, 0xac, 0x02,
            ],
        ),
    ];
    for (stages, bytes) in cases {
        let message = SyncMessage::EncryptionStage(stages.clone());
        assert_eq!(
            jazz::db::encode_frames(message).unwrap(),
            [bytes.to_vec()],
            "{stages:?}"
        );
        assert!(
            matches!(
                jazz::db::decode_message(bytes),
                Ok(SyncMessage::EncryptionStage(decoded)) if decoded == stages
            ),
            "{stages:?}"
        );
    }
}

fn config(node: u8, author: AuthorSubject) -> DbConfig {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    );
    DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )
}

fn open(node: u8, author: AuthorSubject) -> Db {
    block_on(Db::open(config(node, author))).unwrap()
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

/// One side of an in-process link that negotiated `features`; the server
/// side logs what it sends down.
struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    log: Option<Rc<RefCell<Vec<SyncMessage>>>>,
    features: WireFeatures,
    /// Whether it reports `features` as known
    /// ([`Transport::features_known`]); false, as a binding that never
    /// reports them.
    known: bool,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if let Some(log) = &self.log {
            log.borrow_mut().push(message.clone());
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    fn features(&self) -> WireFeatures {
        self.features
    }

    fn features_known(&self) -> bool {
        self.known
    }
}

/// `client` connected to `server` over a link that negotiated `features`;
/// what the server sent down it.
struct Link {
    _upstream: Upstream,
    sent: Rc<RefCell<Vec<SyncMessage>>>,
}

impl Link {
    /// The message kinds the server sent, in order.
    fn kinds(&self) -> Vec<&'static str> {
        self.sent.borrow().iter().map(SyncMessage::kind).collect()
    }

    /// The stages the server sent, in order.
    fn stages(&self) -> Vec<EncryptionStage> {
        self.sent
            .borrow()
            .iter()
            .filter_map(|message| match message {
                SyncMessage::EncryptionStage(stages) => Some(stages.current),
                _ => None,
            })
            .collect()
    }
}

fn connect(server: &Db, client: &Db, features: WireFeatures) -> Link {
    connect_reporting(server, client, features, true)
}

/// [`connect`], with the client side reporting its features as known or
/// not.
fn connect_reporting(server: &Db, client: &Db, features: WireFeatures, known: bool) -> Link {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let upstream = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        log: None,
        features,
        known,
    })));
    server
        .accept_subscriber(
            Box::new(Pipe {
                out: down,
                inbound: up,
                log: Some(sent.clone()),
                features,
                known: true,
            }),
            alice(),
        )
        .unwrap();
    Link {
        _upstream: upstream,
        sent,
    }
}

fn pump(dbs: &[&Db]) {
    for _ in 0..8 {
        for db in dbs.iter().rev() {
            block_on(db.tick()).unwrap();
        }
    }
}

fn authority() -> Db {
    let server = open(0x01, AuthorSubject::SYSTEM);
    block_on(server.set_authority()).unwrap();
    server
}

/// Alice's link negotiated the stage: the authority's stage reaches her
/// right after her `Welcome`, and each change reaches her once; the same
/// stage set again sends nothing.
///
/// ```text
/// host ──set(unpublished-only@5)──► authority ──Welcome, Stage──► alice
/// host ──set(refuse@5,9)─────────► authority ──Stage───────────► alice
/// host ──set(refuse@5,9) again───► authority   (nothing)
/// ```
#[test]
fn a_negotiated_link_is_told_the_stage_after_its_welcome_and_on_each_change() {
    let server = authority();
    let first = EncryptionStage::UnpublishedOnly { from: 5 };
    server.set_encryption_stage(first);
    let alice_db = open(0x02, alice());
    assert_eq!(alice_db.encryption_stage(), None, "nothing received yet");
    let version = alice_db.encryption_stage_version();
    let link = connect(&server, &alice_db, current_wire_features());
    pump(&[&server, &alice_db]);

    let kinds = link.kinds();
    let welcome = kinds.iter().position(|kind| *kind == "Welcome").unwrap();
    assert_eq!(
        kinds.get(welcome + 1),
        Some(&"EncryptionStage"),
        "{kinds:?}"
    );
    assert_eq!(alice_db.encryption_stage(), Some(first));
    assert_ne!(alice_db.encryption_stage_version(), version);

    let version = alice_db.encryption_stage_version();
    let refused = EncryptionStage::Refuse {
        unpublished_from: 5,
        from: 9,
    };
    server.set_encryption_stage(refused);
    pump(&[&server, &alice_db]);
    assert_eq!(alice_db.encryption_stage(), Some(refused));
    assert_ne!(alice_db.encryption_stage_version(), version);

    let version = alice_db.encryption_stage_version();
    server.set_encryption_stage(refused);
    pump(&[&server, &alice_db]);
    assert_eq!(link.stages(), [first, refused], "each change once");
    assert_eq!(alice_db.encryption_stage_version(), version);
}

/// Alice's link did not negotiate the stage (her build, or her server's,
/// predates it): the authority never sends one, however it changes, and
/// her store reads none.
#[test]
fn a_link_without_the_feature_is_never_told_the_stage() {
    let server = authority();
    server.set_encryption_stage(EncryptionStage::UnpublishedOnly { from: 3 });
    let alice_db = open(0x02, alice());
    let link = connect(
        &server,
        &alice_db,
        current_wire_features() & !FEATURE_ENCRYPTION_STAGE,
    );
    pump(&[&server, &alice_db]);
    assert!(link.kinds().contains(&"Welcome"), "{:?}", link.kinds());
    server.set_encryption_stage(EncryptionStage::Refuse {
        unpublished_from: 3,
        from: 4,
    });
    pump(&[&server, &alice_db]);
    assert_eq!(link.stages(), []);
    assert_eq!(alice_db.encryption_stage(), None);
    assert_eq!(alice_db.encryption_stage_version(), 0);
}

/// A relay (a browser's shared worker, an edge) passes its upstream's
/// stage on to its own sessions that negotiated it, and each change after,
/// in the tick the change arrives.
///
/// ```text
/// authority ──Stage──► relay ──Stage──► alice's tab
/// ```
#[test]
fn a_relay_passes_the_stage_on() {
    let server = authority();
    let first = EncryptionStage::UnpublishedOnly { from: 2 };
    server.set_encryption_stage(first);
    let relay = open(0x03, alice());
    let tab = open(0x04, alice());
    block_on(tab.set_non_durable_client());
    let _upstream = connect(&server, &relay, current_wire_features());
    let tab_link = connect(&relay, &tab, current_wire_features());
    pump(&[&server, &relay, &tab]);
    assert_eq!(relay.encryption_stage(), Some(first));
    assert_eq!(tab.encryption_stage(), Some(first));

    let next = EncryptionStage::Accept;
    server.set_encryption_stage(next);
    block_on(server.tick()).unwrap();
    block_on(relay.tick()).unwrap();
    assert_eq!(
        tab_link.stages(),
        [first, next],
        "the relay passes a change on in the tick it arrives"
    );
    pump(&[&server, &relay, &tab]);
    assert_eq!(tab.encryption_stage(), Some(next));
    assert_eq!(tab_link.stages(), [first, next]);
}

/// A lowered stage reaches a negotiated client with the stricter stages it
/// was lowered from, so rows accepted under them keep their rules there.
#[test]
fn a_lowered_stage_reaches_the_client_with_its_earlier_stages() {
    let server = authority();
    let lowered = EncryptionStages {
        current: EncryptionStage::Accept,
        earlier: vec![EarlierEncryptionStage {
            stage: EncryptionStage::Refuse {
                unpublished_from: 5,
                from: 9,
            },
            through: 12,
        }],
    };
    server.set_encryption_stages(lowered.clone());
    let alice_db = open(0x02, alice());
    let _link = connect(&server, &alice_db, current_wire_features());
    pump(&[&server, &alice_db]);
    assert_eq!(alice_db.encryption_stage(), Some(EncryptionStage::Accept));
    assert_eq!(alice_db.encryption_stages(), Some(lowered));
}

/// A replica stores the stage its core last sent: reopened with no
/// connection, it still knows it, with the stages it was lowered from, so
/// it does not write as if its core accepted classical keys. A store that
/// was never told one still reads none.
#[test]
fn a_replica_keeps_the_stage_across_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("alice.sqlite");
    let open_alice = || {
        block_on(Db::open_at(
            config(0x02, alice()),
            &path,
            jazz::db::FileOptions::default(),
        ))
        .unwrap()
    };
    assert_eq!(open_alice().encryption_stage(), None);
    let told = EncryptionStages {
        current: EncryptionStage::Refuse {
            unpublished_from: 5,
            from: 14,
        },
        earlier: vec![EarlierEncryptionStage {
            stage: EncryptionStage::Refuse {
                unpublished_from: 5,
                from: 9,
            },
            through: 12,
        }],
    };
    {
        let server = authority();
        server.set_encryption_stages(told.clone());
        let alice_db = open_alice();
        let _link = connect(&server, &alice_db, current_wire_features());
        pump(&[&server, &alice_db]);
        assert_eq!(alice_db.encryption_stages(), Some(told.clone()));
    }
    let reopened = open_alice();
    assert_eq!(reopened.encryption_stages(), Some(told));
}

/// A replica tells whether its upstream sends the stage: not before the
/// connection's `Welcome`, then as its link negotiated it, so a client can
/// tell a stage on its way from a core that predates it.
#[test]
fn a_replica_tells_whether_its_upstream_sends_the_stage() {
    let server = authority();
    let alice_db = open(0x02, alice());
    assert_eq!(
        alice_db.upstream_sends_encryption_stage(),
        None,
        "no upstream"
    );
    let _link = connect(&server, &alice_db, current_wire_features());
    assert_eq!(
        alice_db.upstream_sends_encryption_stage(),
        None,
        "not welcomed yet"
    );
    pump(&[&server, &alice_db]);
    assert_eq!(alice_db.upstream_sends_encryption_stage(), Some(true));

    let bob_db = open(0x03, alice());
    let _older = connect(
        &server,
        &bob_db,
        current_wire_features() & !FEATURE_ENCRYPTION_STAGE,
    );
    pump(&[&server, &bob_db]);
    assert_eq!(bob_db.upstream_sends_encryption_stage(), Some(false));
}

/// An authority whose host never set a stage tells a negotiated link
/// `Accept` after its `Welcome` (what a stage never set means), so a client
/// waiting for its core's stage is not left waiting; a relay that holds
/// none sends nothing until its upstream's arrives, then passes that on.
#[test]
fn an_authority_with_no_stage_set_tells_accept_and_a_relay_waits_for_its_upstream() {
    let server = authority();
    let alice_db = open(0x02, alice());
    let link = connect(&server, &alice_db, current_wire_features());
    pump(&[&server, &alice_db]);
    let kinds = link.kinds();
    let welcome = kinds.iter().position(|kind| *kind == "Welcome").unwrap();
    assert_eq!(
        kinds.get(welcome + 1),
        Some(&"EncryptionStage"),
        "{kinds:?}"
    );
    assert_eq!(link.stages(), [EncryptionStage::Accept]);
    assert_eq!(alice_db.encryption_stage(), Some(EncryptionStage::Accept));

    // Setting a stage later reaches the client as any change.
    let refused = EncryptionStage::Refuse {
        unpublished_from: 3,
        from: 3,
    };
    server.set_encryption_stage(refused);
    pump(&[&server, &alice_db]);
    assert_eq!(alice_db.encryption_stage(), Some(refused));

    // A relay with no upstream link yet holds no stage and tells its
    // sessions nothing; once connected it passes its upstream's on.
    let relay = open(0x03, alice());
    let tab = open(0x04, alice());
    block_on(tab.set_non_durable_client());
    let tab_link = connect(&relay, &tab, current_wire_features());
    pump(&[&relay, &tab]);
    assert_eq!(tab_link.stages(), []);
    let _upstream = connect(&server, &relay, current_wire_features());
    pump(&[&server, &relay, &tab]);
    assert_eq!(tab_link.stages(), [refused]);
}

/// A relay whose upstream link was welcomed without the stage (a core that
/// predates it, or a host that carries the upstream's frames itself and
/// does not report its features) tells its own negotiated sessions
/// `Accept`, which is what that upstream's silence means: a client waiting
/// for a stage is not left waiting. Before the upstream's `Welcome` it
/// tells nothing.
///
/// ```text
/// authority ──(no stage feature)──► relay ──Stage: Accept──► alice's tab
/// ```
#[test]
fn a_relay_whose_upstream_predates_the_stage_tells_accept() {
    let server = authority();
    server.set_encryption_stage(EncryptionStage::Refuse {
        unpublished_from: 3,
        from: 3,
    });
    let relay = open(0x03, alice());
    let tab = open(0x04, alice());
    block_on(tab.set_non_durable_client());
    let tab_link = connect(&relay, &tab, current_wire_features());
    let _upstream = connect(
        &server,
        &relay,
        current_wire_features() & !FEATURE_ENCRYPTION_STAGE,
    );
    block_on(tab.tick()).unwrap();
    block_on(relay.tick()).unwrap();
    assert_eq!(relay.upstream_sends_encryption_stage(), None);
    assert_eq!(
        tab_link.stages(),
        [],
        "nothing before the upstream's Welcome"
    );
    pump(&[&server, &relay, &tab]);
    assert_eq!(relay.upstream_sends_encryption_stage(), Some(false));
    assert_eq!(relay.encryption_stage(), None, "it holds none");
    assert_eq!(tab_link.stages(), [EncryptionStage::Accept]);
    assert_eq!(tab.encryption_stage(), Some(EncryptionStage::Accept));
}

/// A stored stage this build cannot decode (a later encoding, damaged
/// bytes) reads as `Refuse` with cuts at infinity, as an unknown stage
/// does: the replica writes nothing classical and no verdict changes.
#[test]
fn an_undecodable_stored_stage_reads_as_refuse() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("alice.sqlite");
    let open_alice = || {
        block_on(Db::open_at(
            config(0x02, alice()),
            &path,
            jazz::db::FileOptions::default(),
        ))
        .unwrap()
    };
    {
        let server = authority();
        server.set_encryption_stage(EncryptionStage::Accept);
        let alice_db = open_alice();
        let _link = connect(&server, &alice_db, current_wire_features());
        pump(&[&server, &alice_db]);
        assert_eq!(alice_db.encryption_stage(), Some(EncryptionStage::Accept));
        block_on(alice_db.host_write("test_damage", async |conn| {
            conn.execute_batch(
                "UPDATE _jazz_meta SET v = x'ffffffffffffffffffffff' \
                 WHERE k = 'encryption_stages.v1'",
            )
            .await
            .map_err(|error| jazz::db::Error::new(jazz::db::ErrorCode::Storage, error.to_string()))
        }))
        .unwrap();
    }
    assert_eq!(
        open_alice().encryption_stages(),
        Some(
            EncryptionStage::Refuse {
                unpublished_from: u64::MAX,
                from: u64::MAX,
            }
            .into()
        )
    );
}

/// A relay whose upstream link never reported its features (a binding
/// that forgot to) is not taken for one whose upstream predates the stage:
/// it tells its own sessions nothing, so a client behind it writes nothing
/// as if told `accept`. Fails closed.
#[test]
fn a_relay_whose_upstream_never_reported_its_features_tells_nothing() {
    let server = authority();
    let relay = open(0x03, alice());
    let tab = open(0x04, alice());
    block_on(tab.set_non_durable_client());
    let tab_link = connect(&relay, &tab, current_wire_features());
    let _upstream = connect_reporting(&server, &relay, jazz::wire::FEATURE_NONE, false);
    pump(&[&server, &relay, &tab]);
    assert_eq!(relay.upstream_sends_encryption_stage(), None);
    assert_eq!(tab_link.stages(), []);
    assert_eq!(tab.encryption_stage(), None);
    assert_eq!(tab.upstream_sends_encryption_stage(), Some(true));
}
