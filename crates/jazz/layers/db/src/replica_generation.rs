//! replica-generation-v1. The generation belongs to the store, not a schema,
//! account credential, or socket. Zero is the format used before invalidation.
use super::*;

const KEY: &str = "replica_generation_v1";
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
    pub(in crate::db) async fn read_replica_generation(&self) -> Result<u64, Error> {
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

    pub(in crate::db) async fn write_replica_generation(
        &self,
        generation: u64,
    ) -> Result<(), Error> {
        if !(1..=MAX).contains(&generation) {
            return Err(Error::new(
                ErrorCode::Schema,
                "Replica generation is outside the supported range",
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
    /// The durable generation of this replica or authority.
    pub fn replica_generation(&self) -> u64 {
        self.inner.replica_generation.get()
    }

    /// Check the first message before accepting even a pipelined commit.
    /// Discard all stale traffic until the replica joins again after reset.
    pub(super) async fn check_generation(
        &self,
        index: usize,
        input: &mut VecDeque<SyncMessage>,
    ) -> Result<bool, Error> {
        let inner = self.inner.without_overlay();
        let current = self.replica_generation();
        if current == 0
            && inner.sessions.borrow()[index].replica_generation == 0
            && !matches!(input.front(), Some(SyncMessage::JoinGeneration(..)))
        {
            return Ok(true);
        }
        if self.session_features(index) & crate::wire::FEATURE_REPLICA_GENERATION == 0 {
            return Err(Error::new(
                ErrorCode::Protocol,
                "update_required: update Jazz to reset this replica",
            ));
        }
        // A new transport may tick before its Join arrives. A live relay
        // session can instead cross a generation while subscribed.
        {
            let mut sessions = inner.sessions.borrow_mut();
            let session = &mut sessions[index];
            if session.replica_generation != current && session.version.is_some() {
                let mut next = Session::new(session.identity);
                next.claims = session.claims.take();
                next.registrations = session.registrations.take();
                next.generation = session.generation;
                next.bundle = session.bundle;
                next.replica_generation = session.replica_generation;
                let released = session.close(&inner.fan.borrow().dropped);
                *session = next;
                drop(sessions);
                for (query, binding, deleted, view) in released {
                    inner.release_remote(&query, &binding, deleted, &view, RemoteReach::REMOTE);
                }
                inner.forget_relayed(index);
            } else if input.is_empty()
                && !session.retry_generation
                && session.replica_generation != current
                && session.generation_notice.is_none()
            {
                return Ok(false);
            }
        }
        let (peer, notified, subscriber) = {
            let mut sessions = inner.sessions.borrow_mut();
            let session = &mut sessions[index];
            if session.replica_generation != current && session.generation_notice.is_some() {
                while input
                    .front()
                    .is_some_and(|m| !matches!(m, SyncMessage::JoinGeneration(..)))
                {
                    input.pop_front();
                }
            }
            if let Some(SyncMessage::JoinGeneration(generation, version, known)) = input.front_mut()
            {
                session.replica_generation = *generation;
                *input.front_mut().unwrap() = SyncMessage::Join {
                    version: *version,
                    known: std::mem::take(known),
                };
            }
            (
                session.replica_generation,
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
            let namespace = inner
                .namespace()
                .await?
                .ok_or_else(|| Error::new(ErrorCode::Protocol, "Missing replica authority"))?;
            let ports = self.inner.transports.borrow();
            let port = ports.get(&subscriber).expect("open session");
            match port
                .transport
                .borrow_mut()
                .send(SyncMessage::ReplicaGeneration(current, namespace))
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

    // Called inside sync_tick's transaction, under the store's write lease.
    // Keep the schema, authority identity, keys, and transaction high-water
    // mark. Never drop arbitrary tables a host keeps in the same SQL file.
    pub(super) async fn prepare_replica_reset(
        &self,
        generation: u64,
        namespace: [u8; 16],
    ) -> Result<(), Error> {
        let inner = self.inner.without_overlay();
        if inner.authority.get()
            || inner.upstream_features() & crate::wire::FEATURE_REPLICA_GENERATION == 0
            || generation > MAX
        {
            inner.refuse_upstream(Error::new(
                ErrorCode::Protocol,
                "Invalid replica generation notice",
            ));
            return Ok(());
        }
        let prior = inner.stored_namespace().await?;
        if prior.is_some_and(|known| known != namespace) {
            inner.refuse_upstream(authority_changed());
            return Ok(());
        }
        if generation <= self.replica_generation() {
            inner.refuse_upstream(Error::new(
                ErrorCode::ReplicaReset,
                "Server replica generation did not advance. Check the backup before reconnecting.",
            ));
            return Ok(());
        }
        // A never-bound store has no cache from a previous generation.
        // Preserve writes made before its first connection.
        let clear = prior.is_some();
        inner.reset_prepared.set(Some((generation, clear)));
        inner.persist_namespace(namespace).await?;
        inner.write_replica_generation(generation).await?;
        if !clear {
            return Ok(());
        }
        inner
            .persist_meta("replica_tx_floor_v1", inner.seq.get())
            .await?;
        inner.persist_meta("known", 0).await?;
        let mut tables = inner.names().stored_tables();
        tables.extend(tables.iter().map(|t| format!("{t}__h")).collect::<Vec<_>>());
        // Only these Jazz-owned tables belong to the replica. The store
        // lazily creates some of them. A host may keep unrelated tables.
        const STATE: &[&str] = &[
            "_jazz_pending",
            "_jazz_pending_cells",
            "_jazz_pending_deltas",
            "_jazz_pending_ops",
            "_jazz_pending_read_rows",
            "_jazz_pending_read_views",
            "_jazz_pending_reads",
            "_jazz_pending_rows",
            "_jazz_rejected",
            "_jazz_rejected_cells",
            "_jazz_rejected_deltas",
            "_jazz_rejected_ops",
            "_jazz_transactions",
            "_jazz_origin_entries",
            "_jazz_refused_repairs",
            "_jazz_withheld",
            "_jazz_pruned_txs",
            "_jazz_purged_v1",
            "_jazz_counter_totals_v1",
            "_jazz_watermarks",
            "_jazz_lv_edge",
            "_jazz_lv_epoch",
            "_jazz_lv_node",
            "_jazz_lv_offload",
            "_jazz_lv_offload_delete",
            "_jazz_lv_receipt",
            "_jazz_lv_reclaim",
            "_jazz_lv_root",
            "_jazz_lv_unpushed",
            "_jazz_lv_upload",
            "_jazz_lv_upload_node",
            "_jazz_lv_via",
        ];
        for name in tables
            .iter()
            .map(String::as_str)
            .chain(STATE.iter().copied())
        {
            if crate::schema_objects::has_table(&inner.conn, name).await? {
                inner
                    .exec(&format!("DELETE FROM main.{}", quote(name)), [])
                    .await
                    .map_err(storage)?;
            }
        }
        Ok(())
    }

    // Publish only after the SQL scope committed. Reissue live queries with
    // no since point, including those whose rows never changed upstream.
    pub(super) async fn finish_replica_reset(&self) {
        let inner = self.inner.without_overlay();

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
            ErrorCode::ReplicaReset,
            "The server invalidated this replica. Its pending changes were discarded.",
        );
        {
            let mut guard = inner.client_mut().unwrap();
            let c = &mut *guard;
            let mut fresh = Client::new(c.node);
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
fn replica_generation_v1_bytes() {
    for (message, bytes) in [
        (
            join(300, [1; 16], vec![]),
            [&[26, 172, 2][..], &[1; 16], &[0]].concat(),
        ),
        (
            SyncMessage::ReplicaGeneration(300, [2; 16]),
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
