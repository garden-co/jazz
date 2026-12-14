//! Saving encrypted text merges (`E2EE_PROTOCOL.md` §5.7 "Resolving", §1.4
//! R20, `INV-E2EE-MERGE-4`; core hooks H12 "Resolution sealing").
//!
//! Every key holder derives a pending mark's effective value on its own
//! ([`crate::merges`]); this module decides which of those derivations a
//! client also **saves**, as a resolution row of `__e2ee_merge_resolutions`,
//! and when:
//!
//! ```text
//!   read derives a pending mark ──► Resolver::observe ──┐
//!                                                       │  due?
//!   trigger                          due                ▼
//!   ─────────────────────────────── ─────────────────  resolve pass (runtime):
//!   writer, after its own write      at once             seal under the newest key
//!   explicit write of the row        at once             insert ONE resolution
//!   live query holding the row       2 s + 0–2 s          as a commit of its own
//!   one-shot read                    never              ──► fate:
//!                                                         accepted        done
//!                                                         already-resolved adopt (done)
//!                                                         stale-inputs    refetch, retry once
//!                                                         authorization-  stop for the row
//!                                                           denied
//!                                                         no-such-pending, report, no retry
//!                                                           malformed, …
//! ```
//!
//! Resolving is an optimisation: correctness never depends on it, since
//! every reader derives a pending mark anyway. So a resolution is never
//! part of an application transaction, never batched with another write
//! (R20 refuses that as `malformed`), and any doubt ends in not resolving.
//!
//! **Permission, as far as the client knows.** A replica does not hold its
//! session's claims, so it cannot evaluate the target table's update
//! policy. It resolves until the authority refuses it `authorization-denied`
//! for a row, and then never again for that row for as long as this client
//! runs: the memo is scoped to the session (sign-out clears it, a restart
//! starts afresh). A member granted write access later starts resolving
//! after a restart. The refused attempt costs one round trip and stores
//! nothing.
//!
//! The state here is memory only, like the derived plaintexts: nothing of
//! it is written to the shared store or history.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use jazz::db::Reason;
use jazz::e2ee::MergeMarkRow;
use jazz::ids::RowUuid;
use jazz_e2ee::Zeroizing;
use jazz_e2ee::protocol::records::space::SpaceAddress;
use web_time::Instant;

use futures::FutureExt;
use jazz::db::{Db, InsertOptions, ReadOpts, ReadTier};
use jazz::e2ee::TransactionFate;
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::deployment::artifact::system_tables::MERGE_RESOLUTIONS;
use jazz::tx::DurabilityTier;
use jazz_e2ee::protocol::content::cells::{CellInput, seal_cells};
use jazz_e2ee::protocol::content::{KeyMark, RowTarget};

use crate::merges::{DERIVED_ENTRIES, MarkKey};
use crate::{ClientError, E2eeClient, Report};

/// The resolution delay's fixed part (protocol §5.7): the writer goes first.
pub const RESOLUTION_DELAY: Duration = Duration::from_secs(2);
/// The resolution delay's random part, at most: readers do not stampede.
pub const RESOLUTION_JITTER: Duration = Duration::from_secs(2);
/// How long after its write settled the writer keeps looking for the marks
/// its write got: its settled rows bring them, with their inputs.
pub(crate) const WRITER_WAIT: Duration = Duration::from_secs(10);
/// How often a written row is read again while the resolver waits on it.
pub(crate) const WRITTEN_REREAD: Duration = Duration::from_secs(1);
/// How many written rows the resolver watches at most: the oldest go.
pub(crate) const WRITTEN_ROWS: usize = 1_024;
/// How many resolutions one pass starts at most.
pub(crate) const PER_PASS: usize = 64;

/// What makes a client resolve a mark (protocol §5.7, "Resolving").
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Trigger {
    /// The writer, after its own write settled: the marks its write got.
    Writer,
    /// A client making an explicit write of the row: the row's marks it
    /// knew of when it wrote.
    Write,
    /// A live query holding the row, after the resolution delay: the
    /// fallback resolver.
    Live,
}

/// What a resolution of a mark says.
pub(crate) enum Outcome {
    /// `merged`: the derived value (`None` for null).
    Merged(Option<Zeroizing<String>>),
    /// `unreadable`: the mark's `sent` does not decrypt, or not as the
    /// column's type, under a key this client holds.
    Unreadable,
}

/// An unresolved mark a read derived: everything a resolution of it needs.
pub(crate) struct Seen {
    pub(crate) key: MarkKey,
    pub(crate) row: MergeMarkRow,
    pub(crate) space: SpaceAddress,
    pub(crate) outcome: Outcome,
}

/// A mark this client knows is unresolved.
pub(crate) struct Candidate {
    pub(crate) row: MergeMarkRow,
    pub(crate) space: SpaceAddress,
    pub(crate) outcome: Outcome,
    /// When this client first saw it unresolved: the mark's age, as far
    /// as this client can tell.
    pub(crate) first_seen: Instant,
    /// When it is due, and what made it so; `None`: only one-shot reads
    /// saw it, which never resolve.
    pub(crate) due: Option<(Instant, Trigger)>,
}

/// A row this client wrote, watched for marks to resolve.
struct Written {
    /// When the client wrote it last.
    at: Instant,
    /// Its commits writing the row whose landing is not known yet, as the
    /// passes saw them pending upload.
    txs: BTreeSet<u64>,
    /// The lowest seq one of them landed at: a mark below it was there
    /// when the client wrote (an explicit write's), one above it came
    /// after.
    first: Option<u64>,
    /// When its commits all landed, once seen.
    settled: Option<Instant>,
    /// Whether the read after they landed, which may fetch, was made.
    fetched: bool,
    /// When the resolver last read it.
    read: Option<Instant>,
}

/// A resolution sent, until its fate.
pub(crate) struct InFlight {
    pub(crate) tx: u64,
    pub(crate) trigger: Trigger,
}

/// Counters and gauges of resolving (plan step 8, "Metrics").
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MergeResolutionMetrics {
    /// Marks this client knows are unresolved now (derived, no resolution
    /// seen), whatever their trigger.
    pub unresolved: usize,
    /// The age of the oldest of them, from when this client first saw it.
    pub oldest_unresolved: Option<Duration>,
    /// Resolutions this client sent whose fate is not known yet.
    pub in_flight: usize,
    /// Resolutions the authority accepted, by trigger.
    pub resolved_by_writer: u64,
    pub resolved_by_write: u64,
    /// The fallback resolver (a live query after the delay) resolved
    /// instead of the writer.
    pub resolved_by_fallback: u64,
    /// Resolutions refused `already-resolved`: the stored one was adopted.
    pub adopted: u64,
    /// Resolutions refused `stale-inputs` and retried after a refetch.
    pub retried: u64,
    /// Resolutions refused for any other reason (`authorization-denied`,
    /// `no-such-pending`, `malformed`, …): not retried.
    pub refused: u64,
}

/// The resolver's state (memory only).
#[derive(Default)]
pub(crate) struct Resolver {
    pub(crate) candidates: BTreeMap<MarkKey, Candidate>,
    written: BTreeMap<(String, RowUuid), Written>,
    pub(crate) in_flight: BTreeMap<MarkKey, InFlight>,
    /// Marks resolved, adopted or given up on: never resolved again by
    /// this client.
    done: BTreeSet<MarkKey>,
    /// Marks refused `stale-inputs` once: the retry is their last.
    retried: BTreeSet<MarkKey>,
    /// Marks to resolve at once when next derived: a `stale-inputs` retry.
    rearm: BTreeMap<MarkKey, Trigger>,
    /// Marks of written rows to classify: due at once if they are this
    /// client's own writes' or were there when it wrote (the pass asks
    /// Core which).
    pub(crate) to_classify: BTreeSet<MarkKey>,
    classified: BTreeSet<MarkKey>,
    /// Errors other than R20's answer per mark, until it is done.
    transient: BTreeMap<MarkKey, u8>,
    /// Rows this session had a resolution accepted on: it may update them,
    /// as far as it knows, so their marks go out together.
    allowed: BTreeSet<RowOf>,
    /// Rows (table, row, branch key) the authority refused this session's
    /// resolution of `authorization-denied`.
    denied: BTreeSet<RowOf>,
    pub(crate) metrics: MergeResolutionMetrics,
    /// Tests: seal a wrong `merged` value (the merge with `!` appended), as
    /// a malicious resolver with write access would (protocol §5.7, "The
    /// stored resolution wins").
    #[cfg(any(test, feature = "testing"))]
    pub(crate) tamper: bool,
    /// Tests: seal `merged` values that do not decrypt (the sealed
    /// record's last byte flipped), as a buggy resolver would.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) corrupt: bool,
}

/// A mark's row: (table, row, branch key), what `authorization-denied`
/// is about.
type RowOf = (String, RowUuid, Vec<u8>);

fn row_of(key: &MarkKey) -> RowOf {
    (key.0.clone(), key.1, key.3.clone())
}

fn bounded<T: Ord + Clone>(set: &mut BTreeSet<T>, value: T) {
    if set.len() >= DERIVED_ENTRIES
        && let Some(first) = set.iter().next().cloned()
    {
        set.remove(&first);
    }
    set.insert(value);
}

impl Resolver {
    fn denied(&self, key: &MarkKey) -> bool {
        self.denied.contains(&(key.0.clone(), key.1, key.3.clone()))
    }

    /// A read derived `seen`, an unresolved mark: note it, and set it due
    /// when a trigger holds (a written row, a live read). `jitter` is the
    /// random part of the delay a live read sets.
    pub(crate) fn observe(&mut self, seen: Seen, live: bool, now: Instant, jitter: Duration) {
        let key = seen.key;
        if self.done.contains(&key) || self.in_flight.contains_key(&key) || self.denied(&key) {
            return;
        }
        // A mark of a written row: the pass asks Core whether it is this
        // client's own write's (the writer's), else whether it was there
        // when the client wrote (an explicit write's), once per mark.
        if self.written.contains_key(&(key.0.clone(), key.1)) && !self.classified.contains(&key) {
            bounded(&mut self.to_classify, key.clone());
        }
        let trigger = match self.rearm.remove(&key) {
            Some(trigger) => Some((now, trigger)),
            None if live => Some((now + RESOLUTION_DELAY + jitter, Trigger::Live)),
            None => None,
        };
        if !self.candidates.contains_key(&key) && self.candidates.len() >= DERIVED_ENTRIES {
            // Bounded: drop one that nothing made due.
            if let Some(idle) = self
                .candidates
                .iter()
                .find(|(_, candidate)| candidate.due.is_none())
                .map(|(key, _)| key.clone())
            {
                self.candidates.remove(&idle);
            } else {
                return;
            }
        }
        let candidate = self.candidates.entry(key).or_insert_with(|| Candidate {
            row: seen.row.clone(),
            space: seen.space.clone(),
            outcome: Outcome::Unreadable,
            first_seen: now,
            due: None,
        });
        candidate.row = seen.row;
        candidate.space = seen.space;
        candidate.outcome = seen.outcome;
        // The earliest due time wins: a write's "at once" over a live
        // read's delay, and a live read never postpones what is due.
        candidate.due = match (candidate.due, trigger) {
            (Some(due), Some(new)) if new.0 < due.0 => Some(new),
            (Some(due), _) => Some(due),
            (None, new) => new,
        };
    }

    /// A read found `key` resolved: nothing left to do for it.
    pub(crate) fn resolved(&mut self, key: &MarkKey) {
        if self.candidates.remove(key).is_some() || !self.in_flight.contains_key(key) {
            bounded(&mut self.done, key.clone());
        }
        self.rearm.remove(key);
    }

    /// This client wrote `table`'s row `row` (not a resolution): its marks
    /// are resolved at once, and so are the marks its write gets.
    pub(crate) fn note_write(&mut self, table: &str, row: RowUuid, now: Instant) {
        let key = (table.to_owned(), row);
        if !self.written.contains_key(&key)
            && self.written.len() >= WRITTEN_ROWS
            && let Some(oldest) = self
                .written
                .iter()
                .min_by_key(|(_, written)| written.at)
                .map(|(key, _)| key.clone())
        {
            self.written.remove(&oldest);
        }
        let written = self.written.entry(key).or_insert_with(|| Written {
            at: now,
            txs: BTreeSet::new(),
            first: None,
            settled: None,
            fetched: false,
            read: None,
        });
        written.at = now;
        written.settled = None;
        written.fetched = false;
        written.read = None;
        // Marks of the row known already: due now, as the write's.
        for (mark, candidate) in self.candidates.iter_mut() {
            if mark.0 == table && mark.1 == row && candidate.due.is_none_or(|(at, _)| at > now) {
                candidate.due = Some((now, Trigger::Write));
            }
        }
    }

    /// The written rows and the commits of theirs whose landing is not
    /// known yet.
    pub(crate) fn written_txs(&self) -> Vec<((String, RowUuid), Vec<u64>)> {
        self.written
            .iter()
            .map(|(key, written)| (key.clone(), written.txs.iter().copied().collect()))
            .collect()
    }

    /// What a pass learnt of a written row's commits: `pending`, those
    /// pending upload now; `landed`, earlier ones and the seq each landed
    /// at (`None`: refused, or unknown to the store).
    pub(crate) fn written_commits(
        &mut self,
        row: &(String, RowUuid),
        pending: &[u64],
        landed: &[(u64, Option<u64>)],
        now: Instant,
    ) {
        let Some(written) = self.written.get_mut(row) else {
            return;
        };
        for (tx, at) in landed {
            written.txs.remove(tx);
            if let Some(at) = at {
                written.first = Some(written.first.map_or(*at, |first| first.min(*at)));
            }
        }
        written.txs.extend(pending.iter().copied());
        if written.txs.is_empty() && written.settled.is_none() {
            written.settled = Some(now);
            // Read at once: the settled rows brought the marks.
            written.read = None;
        }
    }

    /// The written rows to read now: a row is read once its write is made
    /// (its known marks) and again once its commits landed (the marks they
    /// got), at most every [`WRITTEN_REREAD`], and forgotten
    /// [`WRITER_WAIT`] after they landed. Each with whether the read may
    /// ask the upstream for what it lacks: only the first read after the
    /// write landed does (its marks' inputs came eagerly, SPEC 8 §8.4);
    /// the others read what the replica holds.
    pub(crate) fn rows_to_read(&mut self, now: Instant) -> Vec<(String, RowUuid, bool)> {
        let mut out = Vec::new();
        self.written.retain(|(table, row), written| {
            if written
                .settled
                .is_some_and(|settled| now.saturating_duration_since(settled) > WRITER_WAIT)
            {
                return false;
            }
            if written
                .read
                .is_none_or(|read| now.saturating_duration_since(read) >= WRITTEN_REREAD)
            {
                let fetch = written.settled.is_some() && !written.fetched;
                written.fetched |= fetch;
                written.read = Some(now);
                out.push((table.clone(), *row, fetch));
            }
            true
        });
        out
    }

    /// A mark of a written row, by seq: the client's own write's (`own`,
    /// Core says) is the writer's, at once. Any other below the seq the
    /// client's write landed at was there when it wrote: the explicit
    /// write's, at once; so is one seen while the write is still pending,
    /// as nothing the replica holds can land after a write not yet
    /// accepted. One above it is another's later write: the live trigger's.
    /// A write whose landing the passes never saw (it landed before one
    /// ran) has only the marks known when it was made (`note_write`).
    pub(crate) fn classified(&mut self, key: &MarkKey, own: bool, now: Instant) {
        self.to_classify.remove(key);
        bounded(&mut self.classified, key.clone());
        let Some(written) = self.written.get(&(key.0.clone(), key.1)) else {
            return;
        };
        let trigger = match (own, written.first, written.txs.is_empty()) {
            (true, _, _) => Trigger::Writer,
            (false, Some(first), _) if key.4 < first => Trigger::Write,
            (false, None, false) => Trigger::Write,
            _ => return,
        };
        if let Some(candidate) = self.candidates.get_mut(key) {
            candidate.due = Some((now, trigger));
        }
    }

    /// The due marks to resolve now, at most [`PER_PASS`], oldest due
    /// first. They leave the candidates: the caller sends each, or drops
    /// it (a later read notes it again).
    pub(crate) fn take_due(&mut self, now: Instant) -> Vec<(MarkKey, Candidate, Trigger)> {
        let mut due: Vec<(Instant, MarkKey)> = self
            .candidates
            .iter()
            .filter_map(|(key, candidate)| {
                let (at, _) = candidate.due?;
                (at <= now && !self.in_flight.contains_key(key)).then(|| (at, key.clone()))
            })
            .collect();
        due.sort();
        // A row this session has not yet had a resolution accepted on has
        // one in flight at a time: until the authority answers, the client
        // does not know it may update the row, and a refusal stops the row
        // after a single attempt.
        let mut probing: BTreeSet<RowOf> = self
            .in_flight
            .keys()
            .map(row_of)
            .filter(|row| !self.allowed.contains(row))
            .collect();
        due.retain(|(_, key)| {
            let row = row_of(key);
            self.allowed.contains(&row) || probing.insert(row)
        });
        due.truncate(PER_PASS);
        due.into_iter()
            .filter_map(|(_, key)| {
                let candidate = self.candidates.remove(&key)?;
                let trigger = candidate.due.map(|(_, trigger)| trigger)?;
                Some((key, candidate, trigger))
            })
            .collect()
    }

    /// When the resolver next has work, if it will: the next candidate
    /// due, or the next read of a written row. The runtime wakes then.
    pub(crate) fn next_due(&self) -> Option<Instant> {
        self.candidates
            .values()
            .filter_map(|candidate| candidate.due.map(|(at, _)| at))
            .chain(self.written.values().map(|written| {
                written
                    .read
                    .map_or(written.at, |read| read + WRITTEN_REREAD)
            }))
            .min()
    }

    /// Whether the resolver has anything to do or wait for.
    pub(crate) fn busy(&self) -> bool {
        !self.in_flight.is_empty() || !self.written.is_empty() || self.next_due().is_some()
    }

    /// A resolution sent.
    pub(crate) fn sent(&mut self, key: MarkKey, tx: u64, trigger: Trigger) {
        self.in_flight.insert(key, InFlight { tx, trigger });
    }

    /// A resolution's fate: `Ok` accepted, `Err` the reason it was refused
    /// (`None`: no reason Jazz names). Whether the caller should refetch
    /// the mark's inputs (a `stale-inputs` retry).
    pub(crate) fn fate(&mut self, key: &MarkKey, fate: Result<(), Fate>) -> FateAction {
        let Some(flight) = self.in_flight.remove(key) else {
            return FateAction::None;
        };
        let metrics = &mut self.metrics;
        let action = match fate {
            Ok(()) => {
                bounded(&mut self.allowed, row_of(key));
                match flight.trigger {
                    Trigger::Writer => metrics.resolved_by_writer += 1,
                    Trigger::Write => metrics.resolved_by_write += 1,
                    Trigger::Live => metrics.resolved_by_fallback += 1,
                }
                FateAction::None
            }
            Err(Fate::AlreadyResolved) => {
                metrics.adopted += 1;
                FateAction::Adopt
            }
            Err(Fate::StaleInputs) if !self.retried.contains(key) => {
                metrics.retried += 1;
                bounded(&mut self.retried, key.clone());
                self.rearm.insert(key.clone(), flight.trigger);
                // Not done: the retry is armed for the next derivation.
                return FateAction::Refetch;
            }
            Err(Fate::AuthorizationDenied) => {
                metrics.refused += 1;
                bounded(&mut self.denied, row_of(key));
                // Nothing of this row is resolved by this session again.
                let (table, row, branch) = (&key.0, key.1, &key.3);
                self.candidates
                    .retain(|mark, _| !(mark.0 == *table && mark.1 == row && mark.3 == *branch));
                FateAction::Stop
            }
            Err(Fate::Transient(_)) => {
                if self.transient.len() >= DERIVED_ENTRIES {
                    self.transient.clear();
                }
                let attempts = self.transient.entry(key.clone()).or_default();
                *attempts += 1;
                if *attempts < TRANSIENT_ATTEMPTS {
                    // Not done: the candidate goes, and a later read notes
                    // the mark again.
                    self.candidates.remove(key);
                    return FateAction::Drop;
                }
                self.transient.remove(key);
                metrics.refused += 1;
                FateAction::Report
            }
            Err(_) => {
                metrics.refused += 1;
                FateAction::Report
            }
        };
        bounded(&mut self.done, key.clone());
        self.candidates.remove(key);
        action
    }

    /// The metrics now.
    pub(crate) fn metrics(&self, now: Instant) -> MergeResolutionMetrics {
        MergeResolutionMetrics {
            unresolved: self.candidates.len(),
            oldest_unresolved: self
                .candidates
                .values()
                .map(|candidate| now.saturating_duration_since(candidate.first_seen))
                .max(),
            in_flight: self.in_flight.len(),
            ..self.metrics.clone()
        }
    }

    /// Forget everything (sign-out, a closed runtime).
    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }
}

/// How the authority answered a resolution, as the resolver tells them
/// apart (protocol §5.7, §7).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Fate {
    AlreadyResolved,
    StaleInputs,
    AuthorizationDenied,
    /// `no-such-pending` or `malformed`: reported, never retried.
    Other(String),
    /// Not R20's answer (a local store error, a link or authority change):
    /// the mark is dropped and noted again by a later read, at most
    /// [`TRANSIENT_ATTEMPTS`] times; then reported like [`Fate::Other`].
    Transient(String),
}

/// How many times a mark is sent and meets an error that is not R20's
/// answer before the client gives up on it.
pub(crate) const TRANSIENT_ATTEMPTS: u8 = 3;

impl Fate {
    pub(crate) fn of(error: &jazz::db::Error) -> Self {
        if error.is_authorization_denied() {
            return Fate::AuthorizationDenied;
        }
        match error.reason {
            Some(Reason::AlreadyResolved) => Fate::AlreadyResolved,
            Some(Reason::StaleInputs) => Fate::StaleInputs,
            Some(Reason::AuthorizationDenied) => Fate::AuthorizationDenied,
            Some(reason @ (Reason::NoSuchPending | Reason::Malformed)) => {
                Fate::Other(reason.as_str().to_owned())
            }
            Some(reason) => Fate::Transient(reason.as_str().to_owned()),
            None => Fate::Transient(error.message.clone()),
        }
    }

    pub(crate) fn name(&self) -> &str {
        match self {
            Fate::AlreadyResolved => "already-resolved",
            Fate::StaleInputs => "stale-inputs",
            Fate::AuthorizationDenied => "authorization-denied",
            Fate::Other(reason) | Fate::Transient(reason) => reason,
        }
    }
}

/// What the caller does after a fate.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FateAction {
    None,
    /// The stored resolution stands: re-read so it is adopted.
    Adopt,
    /// Drop the cached derivation and read the row again: the retry goes
    /// out when it is derived anew.
    Refetch,
    /// Refused `authorization-denied`: stop for the row.
    Stop,
    /// Report it; not retried.
    Report,
    /// Dropped, not done: a later read notes the mark again.
    Drop,
}

/// The resolution row of `key` saying `kind`, with `value` (protocol §1.3):
/// the mark's identity and inputs digest repeated, no refs.
fn resolution_row(
    key: &MarkKey,
    row: &MergeMarkRow,
    kind: &str,
    value: Option<Vec<u8>>,
) -> BTreeMap<String, Value> {
    let some = |value: Value| Value::Nullable(Some(Box::new(value)));
    BTreeMap::from([
        ("tableId".to_owned(), Value::Uuid(row.table_id)),
        ("branch".to_owned(), Value::Bytes(key.3.clone())),
        ("rowId".to_owned(), Value::Uuid(key.1.0)),
        ("columnId".to_owned(), Value::Uuid(row.column_id)),
        ("at".to_owned(), Value::I64(key.4 as i64)),
        ("role".to_owned(), Value::String("resolution".to_owned())),
        ("base".to_owned(), Value::Nullable(None)),
        ("held".to_owned(), Value::Nullable(None)),
        ("sent".to_owned(), Value::Nullable(None)),
        ("chain".to_owned(), Value::Nullable(None)),
        ("inputs".to_owned(), Value::Bytes(row.inputs.clone())),
        ("kind".to_owned(), some(Value::String(kind.to_owned()))),
        (
            "value".to_owned(),
            match value {
                Some(bytes) => some(Value::Bytes(bytes)),
                None => Value::Nullable(None),
            },
        ),
    ])
}

impl E2eeClient {
    /// One resolve pass (protocol §5.7, "Resolving"): take the fates of the
    /// resolutions sent, read the rows this client wrote for their marks,
    /// and send each due mark's resolution, one per commit, never inside
    /// an application transaction. The runtime runs it after every tick it
    /// handles and at [`Self::next_merge_resolution`]; a test or the
    /// simulator calls it directly. A client that never calls it never
    /// resolves, and its reads still derive every mark.
    ///
    /// Without the `e2ee-text-merge` gate there are no marks, and it does
    /// nothing.
    pub async fn resolve_merges(&self, db: &Db) -> Result<(), ClientError> {
        self.ensure_open()?;
        let mut reread: BTreeSet<(String, RowUuid)> = BTreeSet::new();
        // 1. Fates.
        let flights: Vec<(MarkKey, u64)> = self
            .shared
            .merges
            .borrow()
            .resolver
            .in_flight
            .iter()
            .map(|(key, flight)| (key.clone(), flight.tx))
            .collect();
        for (key, tx) in flights {
            let Some(fate) = db
                .observe_transaction(tx, DurabilityTier::Global)
                .now_or_never()
            else {
                continue;
            };
            let fate = match fate {
                Ok(_) => Ok(()),
                Err(error) => {
                    // The runtime's own commit: never an app's rejection.
                    db.mark_rejection_reported(tx);
                    Err(Fate::of(&error))
                }
            };
            let action = self
                .shared
                .merges
                .borrow_mut()
                .resolver
                .fate(&key, fate.clone());
            self.after_fate(&key, action, fate.err(), &mut reread);
        }
        // 2. Rows this client wrote: where its writes of them land, and
        // their marks before and after.
        let written = self.shared.merges.borrow().resolver.written_txs();
        for (row, known) in written {
            let pending = db.pending_upload_txs(&row.0, row.1).unwrap_or_default();
            let mut landed = Vec::new();
            for tx in known.into_iter().filter(|tx| !pending.contains(tx)) {
                match db.transaction_fate(tx).await {
                    Ok(TransactionFate::Accepted(at)) => landed.push((tx, Some(at))),
                    Ok(TransactionFate::Pending) => {}
                    _ => landed.push((tx, None)),
                }
            }
            let now = self.shared.now();
            self.shared
                .merges
                .borrow_mut()
                .resolver
                .written_commits(&row, &pending, &landed, now);
        }
        let now = self.shared.now();
        let written = self.shared.merges.borrow_mut().resolver.rows_to_read(now);
        // Rows to read: an adopted or refetched mark's may fetch; a written
        // row's only on its first read after its write landed.
        let mut reads: BTreeMap<(String, RowUuid), bool> =
            reread.into_iter().map(|row| (row, true)).collect();
        for (table, row, fetch) in written {
            *reads.entry((table, row)).or_default() |= fetch;
        }
        for ((table, row), fetch) in reads {
            // Errors leave the marks unresolved: readers derive them.
            let _ = self.read_row(db, &table, row, fetch).await;
        }
        // Which of the marks those reads found are this client's writes'.
        let classify: Vec<MarkKey> = self
            .shared
            .merges
            .borrow()
            .resolver
            .to_classify
            .iter()
            .cloned()
            .collect();
        let now = self.shared.now();
        for key in classify {
            let own = db.own_commit_at(key.4).await.unwrap_or(false);
            self.shared
                .merges
                .borrow_mut()
                .resolver
                .classified(&key, own, now);
        }
        // 3. Due marks.
        let now = self.shared.now();
        let due = self.shared.merges.borrow_mut().resolver.take_due(now);
        // A space whose mark this runtime has not evaluated (one it has not
        // written since it opened or came back online) waits for a
        // rotation check before any write is given its key (§3.5). The pass
        // reads it as a write would, once per space, so that its writer's
        // resolution is sealed now rather than dropped.
        let unevaluated: BTreeSet<SpaceAddress> = {
            let keys = self.shared.keys.borrow();
            due.iter()
                .map(|(_, candidate, _)| &candidate.space)
                .filter(|space| keys.online && keys.needs_evaluation(space))
                .cloned()
                .collect()
        };
        for space in &unevaluated {
            self.evaluate_mark(db, space).await;
        }
        for (key, candidate, trigger) in due {
            let Some(cells) = self.resolution_cells(&key, &candidate) else {
                // No key to seal under yet: a later read notes it again.
                continue;
            };
            match db
                .insert(MERGE_RESOLUTIONS, cells, InsertOptions::default())
                .await
            {
                Ok(handle) => {
                    self.shared.merges.borrow_mut().resolver.sent(
                        key,
                        handle.mergeable_tx_id(),
                        trigger,
                    );
                }
                // Refused by this replica at once (its shape): a fate.
                Err(error) => {
                    let fate = Fate::of(&error);
                    let action = {
                        let mut merges = self.shared.merges.borrow_mut();
                        merges.resolver.sent(key.clone(), 0, trigger);
                        merges.resolver.fate(&key, Err(fate.clone()))
                    };
                    let mut reread = BTreeSet::new();
                    self.after_fate(&key, action, Some(fate), &mut reread);
                }
            }
        }
        Ok(())
    }

    fn after_fate(
        &self,
        key: &MarkKey,
        action: FateAction,
        fate: Option<Fate>,
        reread: &mut BTreeSet<(String, RowUuid)>,
    ) {
        match action {
            FateAction::None | FateAction::Stop | FateAction::Drop => {}
            // The stored resolution reaches this replica with its target
            // row; reading the row shows it (and reports a mismatch).
            FateAction::Adopt => {
                reread.insert((key.0.clone(), key.1));
            }
            FateAction::Refetch => {
                self.shared.merges.borrow_mut().forget(key);
                reread.insert((key.0.clone(), key.1));
            }
            FateAction::Report => self.shared.report(Report::MergeResolutionRefused {
                table: key.0.clone(),
                id: key.1,
                column: key.2.clone(),
                reason: fate.map(|fate| fate.name().to_owned()).unwrap_or_default(),
            }),
        }
    }

    /// Read `table`'s row `row` for its marks: a resolver's read, not an
    /// app's. Missing inputs are fetched only when `fetch`; otherwise it
    /// reads what the replica holds.
    async fn read_row(
        &self,
        db: &Db,
        table: &str,
        row: RowUuid,
        fetch: bool,
    ) -> Result<(), jazz::db::Error> {
        let query = db.prepare_query(&Query::from(table).filter(eq(col("id"), lit(row.0))))?;
        db.all(
            &query,
            ReadOpts {
                tier: if fetch {
                    ReadTier::LocalFirst
                } else {
                    ReadTier::LocalOnly
                },
                ..Default::default()
            },
        )
        .await?;
        Ok(())
    }

    /// The resolution row of `key` (protocol §5.7): `merged` with the
    /// value sealed afresh under the newest key this client holds for the
    /// row's space, as a write of the target cell would seal it (even when
    /// it equals `sent`), or `unreadable`. `None` when it cannot be sealed
    /// now (no key held, the space not published or waiting for a
    /// rotation, the catalogue unknown).
    fn resolution_cells(
        &self,
        key: &MarkKey,
        candidate: &Candidate,
    ) -> Option<BTreeMap<String, Value>> {
        let text = match &candidate.outcome {
            Outcome::Unreadable => {
                return Some(resolution_row(key, &candidate.row, "unreadable", None));
            }
            Outcome::Merged(text) => text,
        };
        let (table, row, name) = (&key.0, key.1, &key.2);
        let plan = self.shared.plans.get(table)?;
        let codec = plan.columns.get(name)?;
        let value = match text {
            #[cfg(any(test, feature = "testing"))]
            Some(text) if self.shared.merges.borrow().resolver.tamper => {
                Value::String(format!("{}!", text.as_str()))
            }
            Some(text) => Value::String(text.to_string()),
            None => Value::Nullable(None),
        };
        let plaintext = Zeroizing::new(codec.encode(&value)?);
        // A member change not yet taken may mark the space for rotation.
        self.shared.notice_member_changes();
        let keys = self.shared.keys.borrow();
        // Sealed only under a key a write of the row would be given at
        // once: while one waits for a rotation (a removed member may hold
        // the current version), the resolver neither rotates nor reads the
        // device document for the held key (§6.4), so it does not resolve.
        if keys.closed || crate::hooks::waits_for_rotation(&self.shared, &keys, &candidate.space) {
            return None;
        }
        let write = crate::hooks::write_key(
            &keys,
            &self.shared.creations.borrow().dropped,
            &candidate.space,
        )
        .ok()?;
        // A space this client created and has not published: its rows'
        // marks resolve once the space is (a resolution is its commit's
        // only write, so it cannot carry the root).
        if matches!(write.mark(), KeyMark::Unpublished { .. }) {
            return None;
        }
        let catalogue = keys.catalogue.as_ref()?;
        let table_id = catalogue.table(table).ok()?;
        let column = crate::hooks::column(catalogue, table, name, codec).ok()?;
        let suite = self.shared.registry.select(&self.shared.selected).ok()?;
        let row_id = row.0.to_string();
        let target = RowTarget {
            domain: &self.shared.content,
            space: &candidate.space,
            table_id,
            row_id: &row_id,
        };
        let sealed = seal_cells(
            &suite,
            &write,
            &target,
            &[CellInput {
                column,
                value: &plaintext,
                equality: None,
            }],
            &mut **self.shared.random.borrow_mut(),
        )
        .ok()?;
        #[allow(unused_mut)]
        let mut stored = sealed.cells.into_iter().next()?.stored;
        #[cfg(any(test, feature = "testing"))]
        if self.shared.merges.borrow().resolver.corrupt
            && let Some(last) = stored.last_mut()
        {
            *last ^= 0x01;
        }
        Some(resolution_row(key, &candidate.row, "merged", Some(stored)))
    }

    /// Resolving's metrics (plan step 8): unresolved marks this client
    /// knows of and the oldest one's age, and resolutions by trigger, the
    /// fallback resolver's among them.
    pub fn merge_resolution_metrics(&self) -> MergeResolutionMetrics {
        self.shared
            .merges
            .borrow()
            .resolver
            .metrics(self.shared.now())
    }

    /// When the next mark falls due for resolving, if one will: the
    /// runtime runs [`Self::resolve_merges`] then, and whenever the
    /// resolver waits on a fate or a written row.
    pub fn next_merge_resolution(&self) -> Option<Instant> {
        self.shared.merges.borrow().resolver.next_due()
    }

    /// The text a stored cell record of `table`'s row `row`, column
    /// `column` in space row `space` holds, opened under the held keys:
    /// `Some(None)` for null, `None` when it does not open. Tests use it to
    /// read stored resolutions.
    #[cfg(any(test, feature = "testing"))]
    pub fn open_cell_for_test(
        &self,
        table: &str,
        row: RowUuid,
        column: &str,
        space: uuid::Uuid,
        bytes: &[u8],
    ) -> Option<Option<String>> {
        use jazz_e2ee::protocol::content::cells::{Opened, open_cell};
        let plan = self.shared.plans.get(table)?;
        let codec = plan.columns.get(column)?;
        let keys = self.shared.keys.borrow();
        let catalogue = keys.catalogue.as_ref()?;
        let scope = catalogue.table(&plan.entry.scope).ok()?;
        let address = SpaceAddress::new(scope, &space.to_string()).ok()?;
        let target = RowTarget {
            domain: &self.shared.content,
            space: &address,
            table_id: catalogue.table(table).ok()?,
            row_id: &row.0.to_string(),
        };
        let encrypted = crate::hooks::column(catalogue, table, column, codec).ok()?;
        let plaintext = match open_cell(
            &self.shared.registry,
            &keys.held,
            &target,
            &encrypted,
            bytes,
        )
        .ok()?
        {
            Opened::Value(plaintext)
            | Opened::StaleSpace {
                value: plaintext, ..
            } => plaintext,
            _ => return None,
        };
        match codec.decode(&plaintext)? {
            Value::String(text) => Some(Some(text)),
            Value::Nullable(None) => Some(None),
            Value::Nullable(Some(inner)) => match *inner {
                Value::String(text) => Some(Some(text)),
                _ => None,
            },
            _ => None,
        }
    }

    /// Tests: from now on this client's resolver seals wrong `merged`
    /// values (the merge with `!` appended), as a malicious resolver with
    /// write access would. The stored resolution wins everywhere (protocol
    /// §5.7); key holders report `merge-mismatch`.
    #[cfg(any(test, feature = "testing"))]
    pub fn tamper_resolutions_for_test(&self, on: bool) {
        self.shared.merges.borrow_mut().resolver.tamper = on;
    }

    /// Tests: from now on this client's resolver seals `merged` values
    /// that do not decrypt, as a buggy resolver would. Key holders derive
    /// such a mark from its inputs instead (fetching them if need be) and
    /// report `merge-resolution-unreadable` (protocol §5.7).
    #[cfg(any(test, feature = "testing"))]
    pub fn corrupt_resolutions_for_test(&self, on: bool) {
        self.shared.merges.borrow_mut().resolver.corrupt = on;
    }

    /// Whether [`Self::resolve_merges`] has anything to do or wait for.
    pub fn resolving(&self) -> bool {
        self.shared.merges.borrow().resolver.busy()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(at: u64) -> MarkKey {
        (
            "docs".to_owned(),
            RowUuid(uuid::Uuid::nil()),
            "body".to_owned(),
            vec![],
            at,
        )
    }

    fn seen(at: u64) -> Seen {
        Seen {
            key: key(at),
            row: MergeMarkRow {
                table_id: uuid::Uuid::nil(),
                column_id: uuid::Uuid::nil(),
                inputs: vec![0; 16],
            },
            space: SpaceAddress {
                scope_id: "s".to_owned(),
                identifier: "i".to_owned(),
            },
            outcome: Outcome::Unreadable,
        }
    }

    /// A one-shot read never makes a mark due; a live read makes it due
    /// after the delay and its jitter, never before.
    #[test]
    fn only_live_reads_make_marks_due_after_the_delay() {
        let now = Instant::now();
        let mut resolver = Resolver::default();
        resolver.observe(seen(1), false, now, Duration::ZERO);
        assert!(
            resolver
                .take_due(now + Duration::from_secs(3600))
                .is_empty()
        );
        let jitter = Duration::from_millis(1500);
        resolver.observe(seen(1), true, now, jitter);
        assert!(resolver.take_due(now + RESOLUTION_DELAY).is_empty());
        let due = resolver.take_due(now + RESOLUTION_DELAY + jitter);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].2, Trigger::Live);
    }

    /// A write of the row makes its known marks due at once, ahead of a
    /// live read's delay.
    #[test]
    fn a_write_makes_the_rows_marks_due_at_once() {
        let now = Instant::now();
        let mut resolver = Resolver::default();
        resolver.observe(seen(1), true, now, Duration::ZERO);
        resolver.note_write("docs", RowUuid(uuid::Uuid::nil()), now);
        let due = resolver.take_due(now);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].2, Trigger::Write);
    }

    /// `stale-inputs` is retried once; the second is final. Refusals other
    /// than `already-resolved` and `stale-inputs` are not retried, and
    /// `authorization-denied` stops the row.
    #[test]
    fn refusals_are_handled_by_reason() {
        let now = Instant::now();
        let mut resolver = Resolver::default();
        resolver.sent(key(1), 1, Trigger::Writer);
        assert_eq!(
            resolver.fate(&key(1), Err(Fate::StaleInputs)),
            FateAction::Refetch
        );
        resolver.observe(seen(1), false, now, Duration::ZERO);
        assert_eq!(resolver.take_due(now).len(), 1, "the retry is armed");
        resolver.sent(key(1), 2, Trigger::Writer);
        assert_eq!(
            resolver.fate(&key(1), Err(Fate::StaleInputs)),
            FateAction::Report
        );
        resolver.observe(seen(1), true, now, Duration::ZERO);
        assert!(resolver.candidates.is_empty(), "never again");

        resolver.sent(key(2), 3, Trigger::Live);
        assert_eq!(
            resolver.fate(&key(2), Err(Fate::AuthorizationDenied)),
            FateAction::Stop
        );
        resolver.observe(seen(3), true, now, Duration::ZERO);
        assert!(resolver.candidates.is_empty(), "the row is stopped");

        let metrics = resolver.metrics(now);
        assert_eq!((metrics.retried, metrics.refused), (1, 2));
    }

    /// How the authority's answers are told apart: R20's refusals by
    /// reason, `authorization-denied` by itself, anything else transient.
    #[test]
    fn fates_are_told_from_errors() {
        use jazz::db::{Error, ErrorCode};
        let refused =
            |reason: Reason| Fate::of(&Error::with_reason(ErrorCode::WriteRejected, reason, "x"));
        assert_eq!(refused(Reason::AlreadyResolved), Fate::AlreadyResolved);
        assert_eq!(refused(Reason::StaleInputs), Fate::StaleInputs);
        assert_eq!(
            refused(Reason::AuthorizationDenied),
            Fate::AuthorizationDenied
        );
        assert_eq!(
            refused(Reason::NoSuchPending),
            Fate::Other("no-such-pending".to_owned())
        );
        assert_eq!(
            refused(Reason::Malformed),
            Fate::Other("malformed".to_owned())
        );
        assert!(matches!(refused(Reason::KeyPending), Fate::Transient(_)));
        assert!(matches!(
            Fate::of(&Error::new(ErrorCode::NotObserved, "a link went away")),
            Fate::Transient(_)
        ));
    }

    /// Until a resolution of a row is accepted, one of its marks is in
    /// flight at a time; after, they go out together.
    #[test]
    fn an_unproven_row_sends_one_resolution_at_a_time() {
        let now = Instant::now();
        let mut resolver = Resolver::default();
        for at in [1, 2, 3] {
            resolver.observe(seen(at), true, now, Duration::ZERO);
        }
        let later = now + RESOLUTION_DELAY + RESOLUTION_JITTER;
        let first = resolver.take_due(later);
        assert_eq!(first.len(), 1);
        resolver.sent(first[0].0.clone(), 1, Trigger::Live);
        assert!(
            resolver.take_due(later).is_empty(),
            "the first is in flight"
        );
        assert_eq!(resolver.fate(&first[0].0, Ok(())), FateAction::None);
        assert_eq!(resolver.take_due(later).len(), 2, "the row is allowed");
    }

    /// An error that is not R20's answer drops the mark, not done: a later
    /// read notes it again. After [`TRANSIENT_ATTEMPTS`] it is reported.
    #[test]
    fn transient_errors_drop_the_mark_until_the_last_attempt() {
        let now = Instant::now();
        let mut resolver = Resolver::default();
        for attempt in 1..=TRANSIENT_ATTEMPTS {
            resolver.observe(seen(1), true, now, Duration::ZERO);
            assert_eq!(
                resolver.candidates.len(),
                1,
                "noted again, attempt {attempt}"
            );
            resolver.sent(key(1), u64::from(attempt), Trigger::Live);
            let action = resolver.fate(&key(1), Err(Fate::Transient("busy".to_owned())));
            let expected = if attempt < TRANSIENT_ATTEMPTS {
                FateAction::Drop
            } else {
                FateAction::Report
            };
            assert_eq!(action, expected);
        }
        resolver.observe(seen(1), true, now, Duration::ZERO);
        assert!(resolver.candidates.is_empty(), "given up");
    }

    /// Marks of a written row by seq: the client's own write's is the
    /// writer's; one below where its write landed, or seen while the write
    /// is pending, the explicit write's; one above it, nobody's but the
    /// live trigger's.
    #[test]
    fn written_rows_classify_marks_by_seq() {
        let now = Instant::now();
        let row = ("docs".to_owned(), RowUuid(uuid::Uuid::nil()));
        let mut resolver = Resolver::default();
        resolver.note_write("docs", row.1, now);
        // Pending: whatever it sees landed before the write.
        resolver.written_commits(&row, &[7], &[], now);
        resolver.observe(seen(3), false, now, Duration::ZERO);
        resolver.classified(&key(3), false, now);
        // Landed at 10.
        resolver.written_commits(&row, &[], &[(7, Some(10))], now);
        for at in [5, 10, 12] {
            resolver.observe(seen(at), false, now, Duration::ZERO);
            resolver.classified(&key(at), at == 10, now);
        }
        let due: BTreeMap<u64, Trigger> = resolver
            .candidates
            .iter()
            .filter_map(|(key, candidate)| Some((key.4, candidate.due?.1)))
            .collect();
        assert_eq!(
            due,
            BTreeMap::from([
                (3, Trigger::Write),
                (5, Trigger::Write),
                (10, Trigger::Writer)
            ])
        );
    }
}
