//! replica-generation-v1. The generation belongs to the store, not a schema,
//! account credential, or socket. Zero is the format used before invalidation.
use super::*;

const KEY: &str = "replica_generation_v1";
// replica-writer-v1: the host's opening UUID and the fresh writer UUID.
// A host supplying a new writer at every open keeps that behavior.
const WRITER: &str = "replica_writer_v1";
const MAX: u64 = (1 << 53) - 1;

pub(super) fn join(
    generation: u64,
    version: [u8; 16],
    known: Vec<([u8; 16], [u8; 16])>,
) -> SyncMessage {
    if generation == 0 {
        SyncMessage::Join { version, known }
    } else {
        SyncMessage::JoinGeneration(generation, version, known)
    }
}

impl<C: SqlConnection + Send> Store<C> {
    pub(in crate::db) async fn read_client_db_generation(&self) -> Result<u64, Error> {
        match self
            .conn
            .cached_row("SELECT v FROM _jazz_meta WHERE k = ?1", [KEY], |r| {
                r.get::<_, Vec<u8>>(0)
            })
            .await
        {
            Ok(bytes) => bytes
                .try_into()
                .ok()
                .map(u64::from_be_bytes)
                .filter(|n| (1..=MAX).contains(n))
                .ok_or_else(|| Error::new(ErrorCode::Storage, "Invalid replica_generation_v1")),
            Err(crate::storage::SqlError::QueryReturnedNoRows) => Ok(0),
            Err(error) => Err(storage(error)),
        }
    }

    pub(in crate::db) async fn restore_client_db_writer(&self) -> Result<(), Error> {
        let bytes = match self
            .conn
            .cached_row("SELECT v FROM _jazz_meta WHERE k=?1", [WRITER], |row| {
                row.get::<_, Vec<u8>>(0)
            })
            .await
        {
            Ok(bytes) => bytes,
            Err(crate::storage::SqlError::QueryReturnedNoRows) => return Ok(()),
            Err(error) => return Err(storage(error)),
        };
        let ([original, writer], []) = bytes.as_chunks::<16>() else {
            return Err(Error::new(ErrorCode::Storage, "Invalid replica_writer_v1"));
        };
        if original == self.identity.node.as_bytes() {
            self.writer_node
                .set(crate::ids::NodeUuid::from_bytes(*writer));
        }
        Ok(())
    }

    pub(in crate::db) async fn write_client_db_generation(
        &self,
        generation: u64,
    ) -> Result<(), Error> {
        if !(1..=MAX).contains(&generation) {
            return Err(Error::new(
                ErrorCode::Schema,
                "Client database generation is outside the supported range",
            ));
        }
        self.exec(
            "INSERT OR REPLACE INTO _jazz_meta(k,v) VALUES (?1,?2)",
            crate::storage::params![KEY, generation.to_be_bytes().to_vec()],
        )
        .await
        .map_err(storage)?;
        Ok(())
    }
}

impl<C: SqlConnection + Send> Db<C> {
    /// The writer for new transactions. A fresh client database has a new node,
    /// even when the host reuses its opening configuration.
    pub fn writer_node(&self) -> crate::ids::NodeUuid {
        self.inner.writer_node.get()
    }

    /// For hosts whose storage lifecycle spans multiple databases and tabs.
    /// A validated invalidation stops sync with ClientDbResetRequired until
    /// the host disposes this runtime and creates a fresh one.
    pub fn use_host_client_db_reset(&self) {
        self.inner.host_resets_client_db.set(true);
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn fail_next_client_db_open_for_test(&self) {
        self.inner.fail_client_db_open.set(true);
    }

    /// The durable generation of this client database or authority.
    pub fn client_db_generation(&self) -> u64 {
        self.inner.client_db_generation.get()
    }

    /// Check the first message before accepting even a pipelined commit.
    /// Discard all stale traffic until the client database joins again after reset.
    pub(super) async fn check_generation(
        &self,
        index: usize,
        input: &mut VecDeque<SyncMessage>,
    ) -> Result<bool, Error> {
        let inner = self.inner.without_overlay();
        let current = self.client_db_generation();
        if current == 0
            && inner.sessions.borrow()[index].client_db_generation == 0
            && !matches!(input.front(), Some(SyncMessage::JoinGeneration(..)))
        {
            return Ok(true);
        }
        if self.session_features(index) & crate::wire::FEATURE_CLIENT_DB_GENERATION == 0 {
            return Err(Error::new(
                ErrorCode::Protocol,
                crate::wire::CLIENT_DB_RESET_UNSUPPORTED,
            ));
        }
        // A new transport may tick before its Join arrives. A live relay
        // session can instead cross a generation while subscribed.
        {
            let mut sessions = inner.sessions.borrow_mut();
            let session = &mut sessions[index];
            if session.client_db_generation != current && session.version.is_some() {
                let mut next = Session::new(session.identity);
                next.claims = session.claims.take();
                next.registrations = session.registrations.take();
                next.generation = session.generation;
                next.bundle = session.bundle;
                next.client_db_generation = session.client_db_generation;
                let released = session.close(&inner.fan.borrow().dropped);
                *session = next;
                drop(sessions);
                for (query, binding, deleted, view) in released {
                    inner.release_remote(&query, &binding, deleted, &view, RemoteReach::REMOTE);
                }
                inner.forget_relayed(index);
            } else if input.is_empty()
                && !session.retry_generation
                && session.client_db_generation != current
                && session.generation_notice.is_none()
            {
                return Ok(false);
            }
        }
        let (peer, notified, subscriber) = {
            let mut sessions = inner.sessions.borrow_mut();
            let session = &mut sessions[index];
            if session.client_db_generation != current && session.generation_notice.is_some() {
                while input
                    .front()
                    .is_some_and(|m| !matches!(m, SyncMessage::JoinGeneration(..)))
                {
                    input.pop_front();
                }
            }
            if let Some(SyncMessage::JoinGeneration(generation, version, known)) = input.front_mut()
            {
                session.client_db_generation = *generation;
                *input.front_mut().unwrap() = SyncMessage::Join {
                    version: *version,
                    known: std::mem::take(known),
                };
            }
            (
                session.client_db_generation,
                session.generation_notice,
                SubscriberId {
                    slot: index,
                    generation: session.generation,
                },
            )
        };
        if peer == current {
            inner.sessions.borrow_mut()[index].generation_notice = None;
            return Ok(true);
        }
        if notified != Some(current) {
            let namespace = inner.namespace().await?.ok_or_else(|| {
                Error::new(ErrorCode::Protocol, "Missing client database authority")
            })?;
            let ports = self.inner.transports.borrow();
            let port = ports.get(&subscriber).expect("open session");
            match port
                .transport
                .borrow_mut()
                .send(SyncMessage::ClientDbGeneration(current, namespace))
            {
                Ok(()) => inner.sessions.borrow_mut()[index].generation_notice = Some(current),
                Err(TransportError::Backpressure) => {
                    inner.sessions.borrow_mut()[index].retry_generation = true
                }
                Err(TransportError::Failed(e)) => return Err(Error::new(ErrorCode::Protocol, e)),
            }
        }
        Ok(false)
    }

    // Inside sync_tick's transaction, under the store's write lease.
    pub(super) async fn prepare_client_db_reset(
        &self,
        generation: u64,
        namespace: [u8; 16],
    ) -> Result<Option<Self>, Error> {
        let inner = self.inner.without_overlay();
        if inner.authority.get()
            || inner.upstream_features() & crate::wire::FEATURE_CLIENT_DB_GENERATION == 0
            || generation > MAX
        {
            inner.refuse_upstream(Error::new(
                ErrorCode::Protocol,
                "Invalid client database generation notice",
            ));
            return Ok(None);
        }
        let prior = inner.stored_namespace().await?;
        if prior.is_some_and(|known| known != namespace) {
            inner.refuse_upstream(authority_changed());
            return Ok(None);
        }
        if generation <= self.client_db_generation() {
            inner.refuse_upstream(Error::new(
                ErrorCode::ClientDbReset,
                "The server reported an older client database generation. Check the backup before reconnecting.",
            ));
            return Ok(None);
        }
        // A never-bound store has no cache from a previous generation.
        // Preserve writes made before its first connection.
        let clear = prior.is_some();
        if clear && inner.host_resets_client_db.get() {
            inner.resetting.set(true);
            inner.refuse_upstream(Error::new(
                ErrorCode::ClientDbResetRequired,
                "The server invalidated this client database. Replace it before reconnecting.",
            ));
            return Ok(None);
        }
        inner.reset_prepared.set(Some((generation, clear)));
        if !clear {
            inner.persist_namespace(namespace).await?;
            inner.write_client_db_generation(generation).await?;
            return Ok(None);
        }
        self.open_replacement(generation, namespace).await.map(Some)
    }

    // A live Rust Db can be shared by many handles. Keep its connection
    // and lock, replace the entire Jazz schema inside one SQLite transaction
    // and run the same initialization and migrations as a first install.
    async fn open_replacement(&self, generation: u64, namespace: [u8; 16]) -> Result<Self, Error> {
        let inner = self.inner.without_overlay();
        let conn = inner.conn.clone();
        let mut tables = inner.names().stored_tables();
        tables.extend(
            tables
                .iter()
                .map(|name| format!("{name}__h"))
                .collect::<Vec<_>>(),
        );
        // Storage reserves _jazz_* except _jazz_host_* (see format::check).
        // Preserve other tables sharing the file, even on a managed host.
        {
            let mut statement = conn
                .prepare(
                    "SELECT name FROM main.sqlite_master WHERE type='table' \
                 AND lower(name) GLOB '_jazz_*' AND lower(name) NOT GLOB '_jazz_host_*'",
                    false,
                )
                .map_err(storage)?;
            let internal: Vec<String> = statement
                .query_map([], |r| r.get(0))
                .await
                .map_err(storage)?
                .collect()
                .await
                .map_err(storage)?;
            tables.extend(internal);
        }
        for table in tables {
            inner
                .exec(&format!("DROP TABLE IF EXISTS main.{}", quote(&table)), [])
                .await
                .map_err(storage)?;
        }
        crate::format::admit(&conn).await?;
        let writer = crate::ids::NodeUuid::from_bytes(*uuid::Uuid::new_v4().as_bytes());
        let mut config = DbConfig::new(
            inner.owner().jazz.clone(),
            DbIdentity {
                node: writer,
                author: inner.identity.author,
            },
        );
        config.migrations = inner.migrations.borrow().clone();
        config.chunk_store = inner.chunks.offload_store().cloned();
        config.host_chunk_io = inner.chunks.host_io();
        #[cfg(feature = "e2ee-client")]
        {
            config.e2ee = inner.e2ee.clone();
        }
        let fresh = Self::open_initialized(config, conn, None, inner.reopenable, false).await?;
        let new = &fresh.inner;
        new.persist_namespace(namespace).await?;
        new.write_client_db_generation(generation).await?;
        new.exec(
            "INSERT INTO _jazz_meta(k,v) VALUES (?1,?2)",
            crate::storage::params![
                WRITER,
                [*inner.identity.node.as_bytes(), *writer.as_bytes()].concat()
            ],
        )
        .await
        .map_err(storage)?;
        // Old handles wait by local sequence alone. Do not alias them to a
        // new write, even though the upstream deduplicates by (node, seq).
        new.persist_meta("replica_tx_floor_v1", inner.seq.get())
            .await?;
        new.persist_meta("client", 1).await?;
        new.load_client().await?;
        #[cfg(any(test, feature = "testing"))]
        if inner.fail_client_db_open.replace(false) {
            return Err(Error::new(
                ErrorCode::Storage,
                "injected failure opening fresh client database",
            ));
        }
        Ok(fresh)
    }

    // Install the new schema and client only after commit. Keep the host's
    // live subscriptions, transport, identity credentials and wake hooks.
    pub(super) async fn finish_client_db_reset(&self, replacement: Self) {
        let inner = self.inner.without_overlay();
        let new = &replacement.inner;
        inner.chunks.reset_client_db();
        inner.writer_node.set(new.writer_node.get());
        inner.me.set(new.me.get());
        inner.seq.set(new.seq.get());
        inner.owner_version.set(new.owner_version.get());
        inner.withheld_positioned.set(new.withheld_positioned.get());
        inner.seq_uncovered.set(new.seq_uncovered.get());
        inner.creator_armed.set(true);
        inner.creator_stale.set(true);
        inner
            .encryption_stage_version
            .set(inner.encryption_stage_version.get() + 1);
        inner.encryption_stage.swap(&new.encryption_stage);
        inner.names.swap(&new.names);
        inner.owner.swap(&new.owner);
        inner.physical.swap(&new.physical);
        inner.admitted.swap(&new.admitted);
        inner.admitted_types.swap(&new.admitted_types);
        inner.authors.swap(&new.authors);
        inner.facts.swap(&new.facts);
        inner.write_layouts.swap(&new.write_layouts);
        inner.stored_view.swap(&new.stored_view);
        inner.version_stored_views.swap(&new.version_stored_views);
        inner.views.swap(&new.views);
        inner.retention.swap(&new.retention);
        inner.retention_by_version.swap(&new.retention_by_version);
        inner.image_inserts.swap(&new.image_inserts);
        inner.column_codes.swap(&new.column_codes);
        inner.purged.swap(&new.purged);
        inner.refusals.swap(&new.refusals);
        inner.upstream_rejections.swap(&new.upstream_rejections);
        inner.publish_schema();
        for batch in inner.batches.take().into_values() {
            super::super::close_transaction_reads(&batch.reads_state);
        }
        inner.withheld.take();
        inner.own_order.take();
        inner.merge_bases.take();
        inner.origins.take();
        inner.changed.take();
        inner.since_tick.take();
        inner.gone.take();
        inner.removals.take();
        inner.trusted_rows.take();
        inner.pruned_txs.set(None);
        let error = Error::new(
            ErrorCode::ClientDbReset,
            "The server invalidated this client database. Its pending changes were discarded.",
        );
        {
            let mut guard = inner.client_mut().unwrap();
            let c = &mut *guard;
            let mut fresh = new.client.take().expect("fresh client database");
            fresh.port = c.port.clone();
            fresh.hint = c.hint.clone();
            fresh.connection = c.connection;
            fresh.next_id = c.next_id;
            fresh.reads = std::mem::take(&mut c.reads);
            fresh.live_reads = std::mem::take(&mut c.live_reads);
            fresh.pending = c.pending.clone();
            fresh.fates = std::mem::take(&mut c.fates);
            {
                let mut pending = c.pending.borrow_mut();
                for p in pending.iter() {
                    fresh.fates.insert(p.tx, Err(error.clone()));
                }
                *pending = PendingQueue {
                    revision: pending.revision + 1,
                    ..Default::default()
                };
            }
            let queues = &c.port.queues;
            queues.unsent.take();
            queues.wanted.take();
            queues.unavailable.take();
            queues.requested.take();
            queues.behind_reseal.set(false);
            queues.outbox.take();
            for (&id, read) in &mut fresh.reads {
                read.through = None;
                read.context = None;
                if let Some(live) = read.live_mut() {
                    live.holds.clear();
                    live.released.clear();
                    live.visible = None;
                    live.confirmed = None;
                    live.settled_here = false;
                } else {
                    fresh.answers.insert(id, Some(Err(error.clone())));
                }
            }

            *c = fresh;
        }
        inner.reset_everything().await;
    }
}

// Encoding fixtures belong beside the private codec so that a round trip
// cannot accidentally bless a change to both sides of the protocol.
#[cfg(test)]
#[test]
fn client_db_generation_v1_bytes() {
    for (message, bytes) in [
        (
            join(300, [1; 16], vec![]),
            [&[26, 172, 2][..], &[1; 16], &[0]].concat(),
        ),
        (
            SyncMessage::ClientDbGeneration(300, [2; 16]),
            [&[27, 172, 2][..], &[2; 16]].concat(),
        ),
    ] {
        assert_eq!(encode(&message), bytes);
        assert_eq!(
            encode(&postcard::from_bytes::<SyncMessage>(&bytes).unwrap()),
            bytes
        );
    }
    assert_eq!(encode(&300u64), [172, 2]);
}
