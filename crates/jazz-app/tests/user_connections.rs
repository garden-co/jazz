//! A trusted backend client's users (`for_user`): each has a store and a
//! connection of their own, which the server admits as that user.
//!
//! ```text
//! job ─────────────── the job's store ──┐
//! job.for_user("a") ─ A's store ────────┼──► the main backend ──► core
//! job.for_user("b") ─ B's store ────────┘
//! ```
//!
//! They close once unused for `UserConnections::idle`, and at most
//! `UserConnections::max` are open.

#[allow(dead_code)]
#[path = "bindings/guarded.rs"]
mod guarded;
#[allow(dead_code)]
mod relay;

use std::future::Future;
use std::time::Duration;

use futures::StreamExt as _;
use guarded::{NewNote, Note, NoteUpdate, notes};
use jazz_app_support::{
    Advice, AppFiles, AppId, Auth, Backend, Config, DurabilityTier, Error, Jazz, ObjectId,
    ReadTier, Storage, TokenReason, UserConnectionLimitKind, UserConnections, confirm_users_write,
};
use jazz_server::JazzServer;

const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/guarded");
/// Longer than any test may run: what ends was not ended by its limit.
const LONG: Duration = Duration::from_secs(600);
const SOON: Duration = Duration::from_millis(20);

fn files() -> AppFiles {
    AppFiles::read(FIXTURE).unwrap()
}

fn token(token: &'static str) -> impl jazz_app_support::TokenProvider + 'static {
    move |_: TokenReason| async move { Ok(Some(token.to_owned())) }
}

struct World {
    app: AppId,
    relay: relay::Relay,
    a: Jazz,
    b: Jazz,
    backend: Jazz,
    server: JazzServer,
}

impl World {
    async fn start() -> Self {
        let app = AppId::random();
        let server = JazzServer::builder()
            .with_app_id(app)
            .start()
            .await
            .unwrap();
        let backend = Backend::new(
            server.backend_secret(),
            server.admin_secret(),
            "notes-service",
        );
        let config = Config::new(app).server(server.base_url()).backend(backend);
        let backend = Jazz::open(files(), config).await.unwrap();
        let relay = relay::start(
            &server.base_url(),
            app,
            server.backend_secret(),
            server.admin_secret(),
            backend.bundle().unwrap(),
        )
        .await;
        let user = |bearer: &'static str| {
            let config = Config::new(app)
                .server(&relay.endpoint)
                .user(Auth::bearer(token(bearer)));
            Jazz::open(files(), config)
        };
        let (a, b) = (
            user("token-a").await.unwrap(),
            user("token-b").await.unwrap(),
        );
        Self {
            app,
            relay,
            a,
            b,
            backend,
            server,
        }
    }

    async fn job(&self, connections: UserConnections) -> Jazz {
        self.job_with(connections, Storage::Memory).await
    }

    async fn job_with(&self, connections: UserConnections, storage: Storage) -> Jazz {
        let config = Config::new(self.app)
            .server(&self.relay.endpoint)
            .credential(token("machine-trusted"))
            .storage(storage)
            .user_connections(connections);
        Jazz::open(files(), config).await.unwrap()
    }

    async fn end(self, job: Jazz) {
        job.shutdown().await.unwrap();
        self.a.shutdown().await.unwrap();
        self.b.shutdown().await.unwrap();
        self.backend.shutdown().await.unwrap();
    }
}

async fn acting_for(job: &Jazz, user: &str) -> Jazz {
    job.for_user(user, serde_json::Value::Null).await.unwrap()
}

fn owner(user: &Jazz) -> ObjectId {
    ObjectId::from_uuid(user.account().unwrap().0)
}

async fn bodies(jazz: &Jazz) -> Vec<String> {
    let rows = jazz.all_with(notes::query(), ReadTier::Remote).await;
    let mut bodies: Vec<String> = rows.unwrap().into_iter().map(|note| note.body).collect();
    bodies.sort();
    bodies
}

/// Until `check` holds; the test's own limit is only a backstop.
async fn until<F: Future<Output = bool>>(what: &str, mut check: impl FnMut() -> F) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !check().await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("never: {what}"));
}

async fn open(job: &Jazz) -> usize {
    job.open_user_connections().await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_users_connection_closes_unused_and_opens_again_on_the_next_use() {
    let world = World::start().await;
    let job = world.job(UserConnections::default().idle(SOON)).await;
    let as_a = acting_for(&job, "a").await;
    let own = owner(&world.a);
    as_a.insert(NewNote::new(own, "one")).await.unwrap();
    as_a.wait_for_sync().await.unwrap();
    assert_eq!(bodies(&as_a).await, ["one"]);
    until("closed", async || open(&job).await == 0).await;

    let durable = world.a.durable(DurabilityTier::GlobalServer);
    durable.insert(NewNote::new(own, "two")).await.unwrap();
    assert_eq!(bodies(&as_a).await, ["one", "two"]);
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscription_or_an_open_transaction_keeps_it_open() {
    let world = World::start().await;
    let job = world.job(UserConnections::default().idle(SOON)).await;
    let as_a = acting_for(&job, "a").await;
    let as_b = acting_for(&job, "b").await;
    let mut live = as_a.subscribe(notes::query()).await.unwrap();
    live.next().await.unwrap().unwrap();
    // B's closes, long after A's would have.
    bodies(&as_b).await;
    until("only A's is open", async || open(&job).await == 1).await;
    tokio::time::sleep(SOON * 5).await;
    assert_eq!(open(&job).await, 1);
    // Still followed.
    let durable = world.a.durable(DurabilityTier::GlobalServer);
    durable
        .insert(NewNote::new(owner(&world.a), "live"))
        .await
        .unwrap();
    live.next().await.unwrap().unwrap();

    let transaction = as_a.begin_transaction().await.unwrap();
    drop(live);
    tokio::time::sleep(SOON * 5).await;
    assert_eq!(open(&job).await, 1);
    transaction.rollback().await.unwrap();
    until("closed", async || open(&job).await == 0).await;
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_write_is_reported_also_once_the_connection_closed() {
    let world = World::start().await;
    let job = world.job(UserConnections::default().idle(SOON)).await;
    let mut errors = job.mutation_errors().await.unwrap();
    let as_b = acting_for(&job, "b").await;
    as_b.insert(NewNote::new(owner(&world.a), "not B's"))
        .await
        .unwrap();
    // To the trusted client's listener, to the next wait, and in its status.
    tokio::time::timeout(Duration::from_secs(30), errors.next())
        .await
        .unwrap()
        .unwrap();
    until("closed", async || open(&job).await == 0).await;
    let refused = as_b.wait_for_sync().await;
    assert!(
        matches!(&refused, Err(Error::WriteRejected { code, .. }) if code == "permission_denied"),
        "{refused:?}"
    );
    as_b.wait_for_sync().await.unwrap();
    until("counted", async || {
        let status = job.sync_status();
        status.rejected == 1 && status.pending_uploads == 0
    })
    .await;

    // The bindings' wait on the trusted client asks for it by its write, once.
    as_b.insert(NewNote::new(owner(&world.a), "not B's either"))
        .await
        .unwrap();
    let refused = tokio::time::timeout(Duration::from_secs(30), errors.next());
    let write = refused.await.unwrap().unwrap().transaction;
    until("closed", async || open(&job).await == 0).await;
    let confirm = async || {
        job.with_client(move |_| async move { Ok(confirm_users_write(write).await?) })
            .await
    };
    let refused = confirm().await;
    assert!(
        matches!(&refused, Err(Error::WriteRejected { code, .. }) if code == "permission_denied"),
        "{refused:?}"
    );
    confirm().await.unwrap();
    as_b.wait_for_sync().await.unwrap();
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn at_the_limit_a_read_waits_for_a_connection_and_then_fails() {
    let world = World::start().await;
    let full = UserConnections::default().idle(LONG).max(1);
    let job = world.job(full.wait(Duration::from_millis(50))).await;
    let as_a = acting_for(&job, "a").await;
    let as_b = acting_for(&job, "b").await;
    let mut live = as_a.subscribe(notes::query()).await.unwrap();
    live.next().await.unwrap().unwrap();
    let limited = as_b.all(notes::query()).await;
    let Err(Error::UserConnectionLimit(limit)) = &limited else {
        panic!("{limited:?}");
    };
    assert_eq!(limit.limit, UserConnectionLimitKind::Total);
    assert_eq!((limit.max, limit.code()), (1, "user_connection_limit"));
    assert_eq!(limit.setting(), "UserConnections::max");
    drop(live);
    until("a place comes free", async || {
        as_b.all(notes::query()).await.is_ok()
    })
    .await;
    job.shutdown().await.unwrap();

    // With time to wait, the same read is answered once one comes free.
    let job = world.job(full.wait(LONG)).await;
    let as_a = acting_for(&job, "a").await;
    let as_b = acting_for(&job, "b").await;
    let mut live = as_a.subscribe(notes::query()).await.unwrap();
    live.next().await.unwrap().unwrap();
    let reading = tokio::spawn(async move { as_b.all(notes::query()).await });
    drop(live);
    assert_eq!(reading.await.unwrap().unwrap(), vec![]);
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_user_may_have_only_so_many() {
    let world = World::start().await;
    let one_each = UserConnections::default()
        .idle(LONG)
        .max_per_user(1)
        .wait(Duration::from_millis(50));
    let job = world.job(one_each).await;
    let as_a = acting_for(&job, "a").await;
    let mut live = as_a.subscribe(notes::query()).await.unwrap();
    live.next().await.unwrap().unwrap();
    let elsewhere = job
        .for_user("a", serde_json::json!({ "room": "b" }))
        .await
        .unwrap();
    let limited = elsewhere.all(notes::query()).await;
    let Err(Error::UserConnectionLimit(limit)) = &limited else {
        panic!("{limited:?}");
    };
    assert_eq!(limit.limit, UserConnectionLimitKind::PerUser);
    assert_eq!(limit.setting(), "UserConnections::max_per_user");
    // Nobody else is held up.
    assert_eq!(bodies(&acting_for(&job, "b").await).await, [""; 0]);
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queued_write_uploads_once_a_connection_comes_free_and_before_close_ends() {
    let world = World::start().await;
    let full = UserConnections::default().idle(LONG).max(1).wait(LONG);
    let job = world.job(full).await;
    let as_a = acting_for(&job, "a").await;
    let as_b = acting_for(&job, "b").await;
    let mut live = as_a.subscribe(notes::query()).await.unwrap();
    live.next().await.unwrap().unwrap();
    let own = owner(&world.b);
    as_b.insert(NewNote::new(own, "queued")).await.unwrap();
    until("counted", async || job.sync_status().pending_uploads == 1).await;
    // A wait on it ends in time, and doesn't take it back.
    let waited = tokio::time::timeout(Duration::from_millis(50), as_b.wait_for_sync()).await;
    assert!(waited.is_err(), "{waited:?}");
    drop(live);
    as_b.wait_for_sync().await.unwrap();
    assert_eq!(bodies(&world.b).await, ["queued"]);

    // `close` has queued writes go before subscriptions.
    let mut live = as_b.subscribe(notes::query()).await.unwrap();
    live.next().await.unwrap().unwrap();
    as_a.insert(NewNote::new(owner(&world.a), "at close"))
        .await
        .unwrap();
    job.close(LONG).await.unwrap();
    assert_eq!(bodies(&world.a).await, ["at close"]);
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_counts_a_users_unsent_write_also_with_a_persistent_store() {
    let world = World::start().await;
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::Dir(dir.path().to_owned());
    let job = world.job_with(UserConnections::default(), storage).await;
    let as_a = acting_for(&job, "a").await;
    job.disconnect().await.unwrap();
    as_a.insert(NewNote::new(owner(&world.a), "unsent"))
        .await
        .unwrap();
    let closed = job.close(Duration::from_millis(50)).await;
    assert!(
        matches!(closed, Err(Error::Unsynced { pending: 1 })),
        "{closed:?}"
    );
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_local_first_read_waits_for_the_server_but_not_for_a_dead_link() {
    let world = World::start().await;
    let durable = world.a.durable(DurabilityTier::GlobalServer);
    durable
        .insert(NewNote::new(owner(&world.a), "there"))
        .await
        .unwrap();
    let job = world.job(UserConnections::default().idle(SOON)).await;
    let as_a = acting_for(&job, "a").await;
    let local_first = || as_a.all_with(notes::query(), ReadTier::LocalFirst);
    assert_eq!(local_first().await.unwrap().len(), 1);
    until("closed", async || open(&job).await == 0).await;
    // Opened again, it waits again.
    assert_eq!(local_first().await.unwrap().len(), 1);
    until("closed", async || open(&job).await == 0).await;
    world.relay.set_unreachable(true);
    let started = std::time::Instant::now();
    assert_eq!(local_first().await.unwrap(), vec![]);
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
    world.relay.set_unreachable(false);
    world.end(job).await;
}

/// Runs `write` while what clients send is held back, long enough for a
/// read that doesn't wait for it to get ahead.
async fn held_back<F: Future>(world: &World, write: impl FnOnce() -> F) -> F::Output {
    let delay = world.relay.upload_delay();
    delay(Duration::from_millis(500));
    let written = write().await;
    // It is on its way, with that delay, once it left the client.
    tokio::time::sleep(Duration::from_millis(100)).await;
    delay(Duration::ZERO);
    written
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_has_what_the_client_and_its_other_users_wrote_before_it() {
    let world = World::start().await;
    let job = world.job(UserConnections::default().idle(LONG)).await;
    let own = owner(&world.a);
    let as_a = acting_for(&job, "a").await;
    // Another store and connection of the same user.
    let elsewhere = job
        .for_user("a", serde_json::json!({ "room": "b" }))
        .await
        .unwrap();
    for user in [&job, &as_a, &elsewhere] {
        assert_eq!(bodies(user).await, [""; 0]);
    }
    let write = async |by: &Jazz, body: &str| {
        by.insert(NewNote::new(own, body)).await.unwrap();
    };
    held_back(&world, || write(&as_a, "1 a user's")).await;
    assert_eq!(bodies(&elsewhere).await, ["1 a user's"]);
    held_back(&world, || write(&job, "2 the job's")).await;
    assert_eq!(bodies(&as_a).await, ["1 a user's", "2 the job's"]);
    held_back(&world, || write(&as_a, "3 a user's")).await;
    assert_eq!(bodies(&job).await.len(), 3);

    // A transaction's first read, and a subscription's first rows.
    held_back(&world, || write(&as_a, "4 a user's")).await;
    let transaction = elsewhere.begin_serializable_transaction().await.unwrap();
    let read = transaction.all(notes::query()).await;
    assert_eq!(read.unwrap().len(), 4);
    transaction.rollback().await.unwrap();
    held_back(&world, || write(&as_a, "5 a user's")).await;
    let mut live = elsewhere.subscribe(notes::query()).await.unwrap();
    assert_eq!(live.next().await.unwrap().unwrap().added.len(), 5);
    drop(live);

    // One the server refuses neither fails the read nor is reported by it.
    let as_b = acting_for(&job, "b").await;
    bodies(&as_b).await;
    held_back(&world, || write(&as_b, "not b's")).await;
    assert_eq!(bodies(&as_a).await.len(), 5);
    assert!(matches!(
        as_b.wait_for_sync().await,
        Err(Error::WriteRejected { .. })
    ));
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_ends_as_without_the_write_before_it_offline_and_at_the_limit() {
    let world = World::start().await;
    let full = UserConnections::default().idle(LONG).max(1);
    let job = world.job(full.wait(Duration::from_millis(50))).await;
    let as_a = acting_for(&job, "a").await;
    let as_b = acting_for(&job, "b").await;
    let mut live = as_a.subscribe(notes::query()).await.unwrap();
    live.next().await.unwrap().unwrap();
    // Queued: it holds up no user who has a connection.
    as_b.insert(NewNote::new(owner(&world.b), "queued"))
        .await
        .unwrap();
    assert_eq!(bodies(&as_a).await, [""; 0]);
    let elsewhere = job
        .for_user("a", serde_json::json!({ "room": "b" }))
        .await
        .unwrap();
    let limited = elsewhere.all(notes::query()).await;
    assert!(
        matches!(limited, Err(Error::UserConnectionLimit(_))),
        "{limited:?}"
    );
    drop(live);
    job.shutdown().await.unwrap();

    // A link that is down answers a local-first read at once.
    let job = world.job(UserConnections::default().idle(LONG)).await;
    let as_a = acting_for(&job, "a").await;
    let as_b = acting_for(&job, "b").await;
    bodies(&as_b).await;
    world.relay.set_unreachable(true);
    as_b.insert(NewNote::new(owner(&world.b), "unsent"))
        .await
        .unwrap();
    let local = as_a.all_with(notes::query(), ReadTier::LocalFirst);
    let local = tokio::time::timeout(Duration::from_secs(4), local).await;
    assert_eq!(local.expect("ended").unwrap(), vec![]);
    world.relay.set_unreachable(false);
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_that_takes_long_holds_up_other_users_reads_only_so_long() {
    let world = World::start().await;
    let brief = UserConnections::default().idle(LONG);
    let job = world.job(brief.wait(Duration::from_millis(50))).await;
    let as_b = acting_for(&job, "b").await;
    bodies(&as_b).await;
    // Longer than the test: it never arrives.
    let delay = world.relay.upload_delay();
    delay(LONG);
    as_b.insert(NewNote::new(owner(&world.b), "a long upload"))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    delay(Duration::ZERO);
    // Connects only now: none of what it sends is held back.
    let as_a = acting_for(&job, "a").await;
    let read = tokio::time::timeout(Duration::from_secs(30), bodies(&as_a)).await;
    assert_eq!(read.expect("the read goes ahead"), [""; 0]);
    assert_eq!(job.sync_status().pending_uploads, 1);
    world.relay.kick();
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_write_keeps_its_connection_while_it_takes_in_its_source() {
    let world = World::start().await;
    let job = world.job(UserConnections::default().idle(SOON)).await;
    let as_a = acting_for(&job, "a").await;
    let as_b = acting_for(&job, "b").await;
    let (chunks, source) = futures::channel::mpsc::unbounded::<Result<Vec<u8>, String>>();
    chunks.unbounded_send(Ok(b"first, ".to_vec())).unwrap();
    let new = NewNote::new(owner(&world.a), "");
    let written = tokio::spawn({
        let as_a = as_a.clone();
        async move { as_a.insert_streaming(new, notes::body(), source).await }
    });
    // B's connection opens later, and has closed for being idle.
    until("the stream started", async || chunks.is_empty()).await;
    bodies(&as_b).await;
    until("B's closed", async || open(&job).await <= 1).await;
    assert_eq!(open(&job).await, 1);
    chunks.unbounded_send(Ok(b"last".to_vec())).unwrap();
    drop(chunks);
    written.await.unwrap().unwrap();
    as_a.wait_for_sync().await.unwrap();
    assert_eq!(bodies(&world.a).await, ["first, last"]);
    world.end(job).await;
}

/// `jazz.revokeUser`, as the main backend asks the core for it.
async fn end_sessions(world: &World, user: &str) {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    let answer = jazz_native_transport::http_client_builder()
        .build()
        .unwrap()
        .post(format!(
            "{}/apps/{}/admin/accounts/revoke-sessions",
            world.server.base_url(),
            world.app
        ))
        .header("X-Jazz-Admin-Secret", world.server.admin_secret())
        .json(&serde_json::json!({
            "identity": { "issuer": relay::BACKEND_ISSUER, "subject": user },
            "revokedBefore": u64::try_from(now.unwrap().as_millis()).unwrap(),
        }))
        .send()
        .await
        .unwrap();
    assert!(answer.status().is_success(), "{}", answer.status());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_later_sign_in_goes_on_whatever_older_handles_did() {
    for idle in [SOON, LONG] {
        let world = World::start().await;
        let job = world.job(UserConnections::default().idle(idle)).await;
        let own = owner(&world.a);
        let older = acting_for(&job, "a").await;
        older.insert(NewNote::new(own, "one")).await.unwrap();
        older.wait_for_sync().await.unwrap();
        if idle == SOON {
            until("closed", async || open(&job).await == 0).await;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
        end_sessions(&world, "a").await;
        tokio::time::sleep(Duration::from_millis(2)).await;
        let refused =
            tokio::spawn(async move { older.all_with(notes::query(), ReadTier::Remote).await });
        let newer = acting_for(&job, "a").await;
        assert_eq!(bodies(&newer).await, ["one"]);
        assert!(refused.await.unwrap().is_err());
        newer.insert(NewNote::new(own, "two")).await.unwrap();
        newer.wait_for_sync().await.unwrap();
        assert_eq!(bodies(&newer).await, ["one", "two"]);
        world.end(job).await;
    }
}

/// Past this millisecond: sign-ins are told apart by it.
async fn tick() {
    tokio::time::sleep(Duration::from_millis(2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handle_shares_no_connection_of_a_later_sign_in() {
    let world = World::start().await;
    let job = world.job(UserConnections::default().idle(LONG)).await;
    let first = acting_for(&job, "a").await;
    bodies(&first).await;
    tick().await;
    // It shares the first's connection, which states the first's time.
    let second = acting_for(&job, "a").await;
    assert_eq!(bodies(&second).await, [""; 0]);
    assert_eq!(open(&job).await, 1);
    tick().await;
    end_sessions(&world, "a").await;
    tick().await;
    let newer = acting_for(&job, "a").await;
    let own = owner(&world.a);
    let durable = newer.durable(DurabilityTier::GlobalServer);
    durable.insert(NewNote::new(own, "one")).await.unwrap();
    for older in [&first, &second] {
        let read = older.all_with(notes::query(), ReadTier::Remote).await;
        assert!(read.is_err());
        let durable = older.durable(DurabilityTier::GlobalServer);
        assert!(durable.insert(NewNote::new(own, "late")).await.is_err());
    }
    assert_eq!(bodies(&newer).await, ["one"]);
    world.end(job).await;
}

/// The user's own client, unlike one that acts for them, asks the backend who
/// is signed in now.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_users_own_client_reconnects_once_the_server_ended_its_session() {
    let world = World::start().await;
    let own = owner(&world.a);
    let mut live = world.a.subscribe(notes::query()).await.unwrap();
    live.next().await.unwrap().unwrap();
    for body in ["one", "two"] {
        tick().await;
        end_sessions(&world, "a").await;
        let durable = world.a.durable(DurabilityTier::GlobalServer);
        durable.insert(NewNote::new(own, body)).await.unwrap();
        while !format!("{:?}", live.next().await.unwrap().unwrap()).contains(body) {}
    }
    assert_eq!(bodies(&world.a).await, ["one", "two"]);
    let job = world.job(UserConnections::default()).await;
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_read_ends_with_its_session_and_a_later_sign_ins_opens() {
    let world = World::start().await;
    let job = world.job(UserConnections::default().idle(LONG)).await;
    let own = owner(&world.a);
    let older = acting_for(&job, "a").await;
    let durable = older.durable(DurabilityTier::GlobalServer);
    durable.insert(NewNote::new(own, "one")).await.unwrap();
    let mut ended = older.subscribe(notes::query()).await.unwrap();
    ended.next().await.unwrap().unwrap();
    tick().await;
    end_sessions(&world, "a").await;
    tick().await;
    // Whether or not the client heard yet that the session ended.
    let newer = acting_for(&job, "a").await;
    let mut live = newer.subscribe(notes::query()).await.unwrap();
    let first = live.next().await.unwrap().unwrap();
    assert_eq!(first.added.len(), 1);
    while let Some(delta) = ended.next().await {
        if let Err(error) = delta {
            assert!(error.to_string().contains("Revoked"), "{error}");
            break;
        }
    }
    assert!(ended.next().await.is_none());
    drop(live);
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handles_of_ended_sessions_open_no_further_connection() {
    let world = World::start().await;
    let job = world.job(UserConnections::default().idle(SOON)).await;
    let older = acting_for(&job, "a").await;
    bodies(&older).await;
    until("closed", async || open(&job).await == 0).await;
    tick().await;
    let newer = acting_for(&job, "a").await;
    // The newer one's opens first, so the older one gets its own. The
    // transactions keep both open.
    let mut held = Vec::new();
    for handle in [&newer, &older] {
        let transaction = handle.begin_transaction().await.unwrap();
        let mut live = handle.subscribe(notes::query()).await.unwrap();
        live.next().await.unwrap().unwrap();
        held.push((transaction, live));
    }
    assert_eq!(open(&job).await, 2);
    tick().await;
    end_sessions(&world, "a").await;
    for (_, live) in &mut held {
        while live.next().await.unwrap().is_ok() {}
    }
    let read = newer.all_with(notes::query(), ReadTier::Remote).await;
    assert!(read.is_err());
    assert_eq!(open(&job).await, 2);
    let (transaction, _) = held.remove(0);
    transaction.rollback().await.unwrap();
    until("the newer one's closed", async || open(&job).await == 1).await;
    let read = older.all_with(notes::query(), ReadTier::Remote).await;
    assert!(read.is_err());
    assert_eq!(open(&job).await, 1);
    let (transaction, _) = held.remove(0);
    transaction.rollback().await.unwrap();
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_the_ended_session_left_behind_keeps_no_connection() {
    let world = World::start().await;
    // Only the write could keep the place from the next user.
    let full = UserConnections::default().idle(LONG).max(1);
    let job = world.job(full).await;
    let older = acting_for(&job, "a").await;
    bodies(&older).await;
    tick().await;
    end_sessions(&world, "a").await;
    let note = || NewNote::new(owner(&world.a), "late");
    let durable = older.durable(DurabilityTier::GlobalServer);
    assert!(durable.insert(note()).await.is_err());
    older.insert(note()).await.unwrap();
    assert_eq!(bodies(&acting_for(&job, "b").await).await, [""; 0]);
    until("the writes count as refused", async || {
        let status = job.sync_status();
        (status.pending_uploads, status.rejected) == (0, 2)
    })
    .await;
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn advises_on_a_row_the_user_has_not_read() {
    let world = World::start().await;
    let job = world.job(UserConnections::default()).await;
    let durable = world.a.durable(DurabilityTier::GlobalServer);
    let note = durable
        .insert(NewNote::new(owner(&world.a), "one"))
        .await
        .unwrap();
    let change = || NoteUpdate {
        body: Some("changed".to_owned()),
        ..NoteUpdate::default()
    };
    let as_a = acting_for(&job, "a").await;
    assert_eq!(
        as_a.can_update(note.id, change()).await.unwrap(),
        Advice::Allowed
    );
    let as_b = acting_for(&job, "b").await;
    let missing = ObjectId::new();
    for row in [note.id, missing] {
        assert_eq!(
            as_b.can_update(row, change()).await.unwrap(),
            Advice::Denied
        );
        assert_eq!(as_b.can_delete::<Note>(row).await.unwrap(), Advice::Denied);
    }
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_later_sign_in_hears_of_writes_that_never_arrived() {
    let world = World::start().await;
    let job = world.job(UserConnections::default().idle(LONG)).await;
    let older = acting_for(&job, "a").await;
    bodies(&older).await;
    let delay = world.relay.upload_delay();
    // Longer than the test: it never arrives.
    delay(LONG);
    let note = NewNote::new(owner(&world.a), "one");
    older.insert(note).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    end_sessions(&world, "a").await;
    delay(Duration::ZERO);
    tokio::time::sleep(Duration::from_millis(2)).await;
    let newer = acting_for(&job, "a").await;
    assert_eq!(bodies(&newer).await, [""; 0]);
    assert!(newer.wait_for_sync().await.is_err());
    newer.wait_for_sync().await.unwrap();
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connection_an_older_handle_opens_again_is_its_own() {
    let world = World::start().await;
    let job = world.job(UserConnections::default().idle(SOON)).await;
    let older = acting_for(&job, "a").await;
    bodies(&older).await;
    until("closed", async || open(&job).await == 0).await;
    // Signed in later than that, by the clock.
    tokio::time::sleep(Duration::from_millis(2)).await;
    let newer = acting_for(&job, "a").await;
    let mut live = older.subscribe(notes::query()).await.unwrap();
    live.next().await.unwrap().unwrap();
    assert_eq!(open(&job).await, 1);
    let mut newer_live = newer.subscribe(notes::query()).await.unwrap();
    newer_live.next().await.unwrap().unwrap();
    assert_eq!(open(&job).await, 2);
    drop((live, newer_live));
    world.end(job).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queued_write_holds_up_no_read() {
    let world = World::start().await;
    // As long as the limit lets a read wait: only the write's own state counts.
    let full = UserConnections::default().idle(LONG).max(1).wait(LONG);
    let job = world.job(full).await;
    let as_a = acting_for(&job, "a").await;
    let as_b = acting_for(&job, "b").await;
    let mut live = as_a.subscribe(notes::query()).await.unwrap();
    live.next().await.unwrap().unwrap();
    let queued = NewNote::new(owner(&world.b), "queued");
    as_b.insert(queued).await.unwrap();
    let read = tokio::time::timeout(Duration::from_secs(30), bodies(&as_a)).await;
    assert_eq!(read.expect("doesn't wait for it"), [""; 0]);
    drop(live);
    world.end(job).await;
}
