//! What the runtime and its hooks share on the database's thread: the
//! device, the held keys, the catalogue identities the cell contexts name,
//! and the reports reads leave for the runtime.

use jazz_e2ee::protocol::post_quantum::ClassicalKeys;
use std::cell::{Ref, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::rc::Rc;

use jazz::db::{Db, ErrorCode};
use jazz::e2ee::{EncryptionEntry, SpaceAddress as DbSpaceAddress, Unreadable, UnreadableCode};
use jazz::ids::RowUuid;
use jazz_e2ee::RandomSource;
use jazz_e2ee::agility::MechanismConfig;
use jazz_e2ee::protocol::account::build::LocalDevice;
use jazz_e2ee::protocol::content::HeldKeys;
use jazz_e2ee::protocol::domain::{AppDomain, SharedDomain};
use jazz_e2ee::protocol::records::space::SpaceAddress;
use jazz_e2ee::protocol::records::space::SpaceRoot;
use jazz_e2ee::registry::Registry;

use crate::error::ClientError;
use crate::spaces::SpaceKeyState;
use crate::values::ColumnCodec;

/// At most this many reports wait for the runtime; older ones are dropped
/// first (protocol §4.3 keeps a bounded set of the same size).
pub const MAX_REPORTS: usize = 10_000;

/// Keeps a queue bounded, returning its oldest item when it was full.
pub(crate) fn push_bounded<T>(queue: &mut VecDeque<T>, item: T, cap: usize) -> Option<T> {
    let dropped = (queue.len() == cap).then(|| queue.pop_front()).flatten();
    queue.push_back(item);
    dropped
}

/// How long a staged member row is waited for before the write is taken as
/// rejected or abandoned: a space such a row would have changed is served at
/// the next natural moment anyway.
pub(crate) const MEMBER_CHANGE_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// The first wait before a failed operation is tried again, doubling up to
/// the last: the runtime's verification, and the settle of a space whose
/// acquisition failed.
pub(crate) const RETRY_FIRST: std::time::Duration = std::time::Duration::from_millis(250);
pub(crate) const RETRY_LAST: std::time::Duration = std::time::Duration::from_secs(30);

/// A space whose settle failed: how many times in a row, and when it may be
/// tried again (until then its rows are unresolved, not absent). The first
/// failure is retried at the next settle; each later one waits
/// [`RETRY_FIRST`], doubling up to [`RETRY_LAST`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct SettleBackoff {
    pub(crate) failures: u32,
    pub(crate) retry_at: web_time::Instant,
}

impl SettleBackoff {
    /// After one more failure of a space that had failed `previous` times
    /// in a row (none: it had not).
    pub(crate) fn after_failure(previous: Option<&Self>, now: web_time::Instant) -> Self {
        let failures = previous.map_or(0, |backoff| backoff.failures) + 1;
        let wait = match failures {
            1 => std::time::Duration::ZERO,
            n => RETRY_FIRST
                .saturating_mul(1 << (n - 2).min(16))
                .min(RETRY_LAST),
        };
        Self {
            failures,
            retry_at: now + wait,
        }
    }
}

/// Something a read or a load left for the runtime to act on or pass on.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Report {
    /// A cell or row a read left out, or returned with a notice
    /// (protocol §4.3). Listeners ([`crate::E2eeClient::on_report`]) get each
    /// distinct one once.
    Unreadable(Unreadable),
    /// A row a read left out because this device does not hold the version
    /// its cell names: the runtime acquires it (protocol §4.2).
    MissingKey {
        table: String,
        space: DbSpaceAddress,
        epoch_id: String,
    },
    /// A record of the private store that failed its load checks and was
    /// skipped (protocol §6.2, §6.3a).
    SkippedRecord { document: String, reason: String },
    /// A valid sealing key record that did not derive from this account's epoch key.
    ConflictingAccountKey {
        record_id: String,
        signer_id: String,
        epoch_id: String,
    },
    /// The core refused this device's post-quantum keys or the account
    /// rotation that moves its key to them (protocol §2.13): the account
    /// carries on with classical keys, and this runtime does not try again.
    PostQuantumKeysRefused { reason: String },
    /// The core's stage asks this account to move its key to post-quantum
    /// keys (protocol §2.13), but the app's system policies `version` does
    /// not allow the `rotate-keys` rotation that moves it: the app must move
    /// to system policies `required` or later. Nothing is written; the
    /// account keeps its classical key until then.
    PostQuantumRotationNeedsSystemPolicies { version: u32, required: u32 },
    /// The post-quantum key that counts for this device or one of this
    /// account's recovery roots (protocol §2.13) is not the one it
    /// derives: it publishes nothing more for that mechanism, and while
    /// its composite key does not count it signs with its classical key.
    PostQuantumKeyMismatch {
        subject_kind: jazz_e2ee::protocol::records::roster::SubjectKind,
        subject_id: String,
        mechanism: String,
    },
    /// Under `refuse`, this device had not published its post-quantum
    /// keys before the cut, and keys it publishes later never count
    /// (protocol §2.13): nothing new is sealed to it, it cannot write key
    /// records, approvals or rotations, and it cannot be removed. The
    /// account's next read on another device rotates the account key
    /// without it; this device then finds it is no longer active, wipes its
    /// keys and enrols again as a new device
    /// ([`crate::AccountStatus::Reenrolled`]).
    DeviceFrozen { device_id: String },
    /// A sealing key record whose signature this device cannot verify.
    UnsupportedAccountKey {
        record_id: String,
        signer_id: String,
        capability: jazz_e2ee::protocol::error::UnsupportedCapability,
    },
    /// A delivery to this account that provably failed to open or
    /// authenticate (protocol §3.4): nothing is written; the member stays
    /// `key-pending` until an updater rotates.
    InvalidDelivery {
        space: DbSpaceAddress,
        sender: String,
        recipient: String,
        key_epoch_id: String,
    },
    /// A key that opened and passed its own version's marker, but whose
    /// history fails further back (protocol §3.4): the fault is the named
    /// successor's author's; the remedy is a recovery rotation.
    BrokenHistory {
        space: DbSpaceAddress,
        key_epoch_id: String,
        author: String,
    },
    /// The server showed a chain of `space` that does not start with the
    /// prefix this device verified (protocol §3.3, "Forks"): at `depth` the
    /// device verified `held_epoch_id`, and the server shows
    /// `shown_epoch_id`. The read is refused; once per space, depth and
    /// shown version.
    ChainFork {
        space: DbSpaceAddress,
        depth: usize,
        held_epoch_id: String,
        shown_epoch_id: String,
    },
    /// A member account whose current generation is above 0: its encryption
    /// was reset (protocol §2.11), once per space, account and generation.
    AccountReset {
        account: String,
        space: DbSpaceAddress,
        generation: u64,
    },
    /// A space with more member accounts than the design limit
    /// (protocol §3.8), once per space.
    SpaceOverMemberLimit {
        space: DbSpaceAddress,
        members: usize,
    },
    /// The runtime could not verify whether the space needs rotation before a write.
    RotationCheckFailed {
        space: DbSpaceAddress,
        reason: String,
    },
    /// The runtime could not deliver keys to members of the space: the
    /// rest of a rotation (once per attempt), a pass after the space's
    /// members or keys changed, or the startup or reconnect pass over held
    /// spaces, or the app's explicit pass (`keysDeliver`). At most once per
    /// space per round of these. `reason` is `"<code>: <message>"`, as an
    /// explicit pass answers it (see `ClientError::describe`).
    DeliveryFailed {
        space: DbSpaceAddress,
        reason: String,
    },
    /// A row whose `columns` this device wrote under the key of a creation
    /// that did not become the space's (protocol §3.2), so that no other
    /// device can read them. Told once per row and [`RepairState`] while the
    /// client runs, and again after a restart if it still holds.
    RowUnreadableToOthers {
        table: String,
        id: RowUuid,
        columns: Vec<String>,
        space: DbSpaceAddress,
        repair: RepairState,
    },
    /// Compaction retained deliveries because a recipient's account history
    /// could not be evaluated. Reported once per space and protocol reason.
    CompactionSkipped {
        space: DbSpaceAddress,
        reason: &'static str,
    },
    /// The compaction this device runs after a delivery pass over a space
    /// whose current version it rotated to failed or was refused, with its
    /// reason. Keys and deliveries are unaffected; the next pass tries again
    /// unless the authority refused.
    CompactionFailed {
        space: DbSpaceAddress,
        reason: String,
    },
    /// A member of `space` the runtime skipped when delivering the space's
    /// key, for `reason`: its sealing key can never be sealed to (protocol
    /// §2.12), or its account history needs a capability this client lacks
    /// or contradicts itself (§3.4, "A member this client cannot
    /// evaluate"). The others are served; the member gets the key from a
    /// later delivery once that changes, or from a holder that can read it.
    /// Once per space, account and reason.
    UndeliverableMember {
        space: DbSpaceAddress,
        account: String,
        reason: String,
    },
    /// `account`, a member, made the key of `space`, and this device cannot
    /// check it, because that account's history contradicts itself or is not
    /// all there (protocol §3.2). What the device writes there goes on if it
    /// used the key before. Else it waits until the history can be read,
    /// another member's key arrives, or the account is no longer a member.
    /// Told again if it happens again.
    UncheckedSpaceKey {
        space: DbSpaceAddress,
        account: String,
    },
    /// What this device writes in `space` waits: the space has no key this
    /// device can use yet, and this account may not make one (protocol
    /// §5.4). It goes on once a member who may has made it and it arrives
    /// here. Told again if it happens again.
    WritesWaitForSpaceKey { space: DbSpaceAddress },
    /// A rotation the runtime tried before a write to `space`, which failed
    /// or was refused, with its reason. The write is sealed under the
    /// space's current version all the same (protocol §3.5), which a
    /// removed member or device may hold. Told once per failed attempt.
    RotationFailed {
        space: DbSpaceAddress,
        reason: String,
    },
    /// An encrypted text cell's merge went past the merge budget: the
    /// write stands as sent and its concurrent edits stay only in history,
    /// as plaintext Core's host is told (protocol §5.7). Once per mark.
    MergeFallback {
        table: String,
        id: RowUuid,
        column: String,
    },
    /// A stored resolution whose plaintext differs from what this device
    /// derives from the mark's inputs (protocol §5.7, "The stored
    /// resolution wins"): the resolution is shown. Only with the mismatch
    /// check on. Once per mark.
    MergeMismatch {
        table: String,
        id: RowUuid,
        column: String,
    },
    /// A stored `merged` resolution that does not open under the keys this
    /// device holds for its cell (protocol §5.7, "The stored resolution
    /// wins"): it is never an unreadable input, so the device derives the
    /// mark from its inputs instead, and the row is `merge-pending` until
    /// it holds them. Once per mark, as far as this client remembers (a
    /// bounded set: past it, a mark may be told again).
    MergeResolutionUnreadable {
        table: String,
        id: RowUuid,
        column: String,
    },
    /// The authority refused a resolution this client sent for a reason it
    /// does not retry (`no-such-pending`, `malformed`, or one Jazz does not
    /// name; protocol §5.7, "Resolving"). Nothing was stored: readers keep
    /// deriving the mark. `authorization-denied`, `already-resolved` and
    /// `stale-inputs` are handled, not reported.
    MergeResolutionRefused {
        table: String,
        id: RowUuid,
        column: String,
        reason: String,
    },
    /// A report ([`Report::Unreadable`], per space or per row) that no
    /// longer holds: the key was obtained, or the space now has a valid
    /// root, or the account is now a member (protocol §4.3). `id` and
    /// `column` name the row of a per-row report.
    Withdrawn {
        table: String,
        id: Option<RowUuid>,
        column: Option<String>,
        space: DbSpaceAddress,
        code: UnreadableCode,
    },
}

/// Where the repair of one table in one space stands.
#[derive(Debug)]
pub(crate) struct TableRepair {
    /// The connection contexts (`Db::upstream_context`: identity,
    /// permissions, claims) under which every row was tried and the
    /// authority refused some, `None` if unknown.
    pub contexts: BTreeSet<Option<[u8; 32]>>,
    /// When its last attempt began, or ended with a refusal.
    pub last: web_time::Instant,
    /// The attempt that has not tried every row: it runs, or was cut short
    /// (the connection dropped, an error, a step stopped for other work).
    pub unfinished: Option<RepairAttempt>,
}

/// A repair transaction not yet answered: the rows it rewrites, each with
/// the columns.
#[derive(Debug)]
pub(crate) struct SentRepair {
    pub tx: u64,
    pub space: SpaceAddress,
    pub table: String,
    pub rows: Vec<(RowUuid, BTreeSet<String>)>,
}

#[derive(Debug)]
pub(crate) struct RepairAttempt {
    /// The connection context it began under.
    pub context: Option<[u8; 32]>,
    /// The rows refused by themselves so far: going on under the same
    /// context leaves them out.
    pub refused: BTreeSet<RowUuid>,
    /// The halves of the batches refused so far: it goes on with those that
    /// hold rows still to repair, so every refusal brings it further.
    pub halves: Vec<Vec<RowUuid>>,
}

/// What the repair of a row only this device can read waits for (protocol
/// §3.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepairState {
    /// The device holds no real key of the space yet: it rewrites the row
    /// once it does.
    WaitingForKey,
    /// The authority refused the rewrite: the app's rules do not let this
    /// account update the row. The device tries again after a restart, or
    /// when its connection comes back under other permissions.
    Refused,
    /// Nothing: the row was told as one of the others while the client
    /// runs, and is now encrypted under the space's key.
    Repaired,
}

impl RepairState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WaitingForKey => "waiting-for-key",
            Self::Refused => "refused",
            Self::Repaired => "repaired",
        }
    }
}

/// A read left out a row because the version its cell names is not held:
/// what the runtime needs to acquire it and then settle the report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Missing {
    pub(crate) table: String,
    pub(crate) id: RowUuid,
    pub(crate) column: String,
    pub(crate) space: SpaceAddress,
    pub(crate) epoch_id: String,
    /// Whether the authority accepted the version read. One that still waits
    /// on this device, another tab's say, may be sealed again before it goes.
    pub(crate) accepted: bool,
}

/// Cells to repair: by table and row, the row's space and its columns.
pub(crate) type Repairable = BTreeMap<(String, RowUuid), (SpaceAddress, BTreeSet<String>)>;

/// Collects the rows one repair read finds under a refused creation's key.
/// The hooks note into it only while that read itself runs: any other read,
/// even one that runs in between, may be of older data, whose rows a repair
/// has since rewritten.
#[derive(Default)]
pub(crate) struct Collector(RefCell<Option<Repairable>>);

impl Collector {
    /// Runs `read`: its result, and what was noted while it ran.
    pub(crate) async fn during<T>(&self, read: impl Future<Output = T>) -> (T, Repairable) {
        let mut read = std::pin::pin!(read);
        let mut found = Some(Repairable::new());
        let result = std::future::poll_fn(|context| {
            let outer = self.0.replace(found.take());
            let polled = read.as_mut().poll(context);
            found = self.0.replace(outer);
            polled
        })
        .await;
        (result, found.unwrap_or_default())
    }

    /// Notes that `column` of the row opened under a refused creation's key;
    /// nothing outside a repair read.
    pub(crate) fn note(&self, table: &str, row: RowUuid, space: &SpaceAddress, column: &str) {
        let mut noted = self.0.borrow_mut();
        let Some(found) = noted.as_mut() else {
            return;
        };
        let key = (table.to_owned(), row);
        if found.len() >= MAX_REPORTS && !found.contains_key(&key) {
            return;
        }
        found
            .entry(key)
            .or_insert_with(|| (space.clone(), BTreeSet::new()))
            .1
            .insert(column.to_owned());
    }
}

/// What identifies a report for deduplication (protocol §4.3).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ReportKey {
    table: String,
    id: Option<RowUuid>,
    column: Option<String>,
    code: UnreadableCode,
    space: Option<SpaceAddress>,
}

impl ReportKey {
    fn of(unreadable: &Unreadable) -> Self {
        Self {
            table: unreadable.table.clone(),
            id: unreadable.id,
            column: unreadable.column.clone(),
            code: unreadable.code,
            space: unreadable.space.as_ref().map(unchecked_address),
        }
    }
}

/// A report listener.
pub(crate) type Listener = Rc<dyn Fn(&Report)>;

/// The reports delivered to listeners: each distinct report once, in a
/// bounded least-recently-used set, which a listener registered later
/// receives first (protocol §4.3).
#[derive(Default)]
pub(crate) struct Published {
    /// Events already delivered, by what makes each one the same event.
    events: std::collections::HashSet<String>,
    event_order: VecDeque<String>,
    tick: u64,
    seen: HashMap<ReportKey, (u64, Unreadable)>,
    order: BTreeMap<u64, ReportKey>,
    listeners: Vec<Listener>,
}

impl Published {
    /// Remembers the last MAX_REPORTS distinct event identities in publication order.
    fn insert_event(&mut self, key: String) -> bool {
        if !self.events.insert(key.clone()) {
            return false;
        }
        if let Some(oldest) = push_bounded(&mut self.event_order, key, MAX_REPORTS) {
            self.events.remove(&oldest);
        }
        true
    }

    /// Has the event `key` told again when it happens again.
    pub(crate) fn forget_event(&mut self, key: &str) {
        if self.events.remove(key) {
            self.event_order.retain(|told| told != key);
        }
    }

    /// Takes `unreadable`, returning whether it is new.
    fn insert(&mut self, unreadable: Unreadable) -> bool {
        let key = ReportKey::of(&unreadable);
        self.tick += 1;
        let tick = self.tick;
        let fresh = match self.seen.insert(key.clone(), (tick, unreadable)) {
            Some((old, _)) => {
                self.order.remove(&old);
                false
            }
            None => true,
        };
        self.order.insert(tick, key);
        while self.order.len() > MAX_REPORTS {
            if let Some((_, oldest)) = self.order.pop_first() {
                self.seen.remove(&oldest);
            }
        }
        fresh
    }

    /// The reports still held, oldest first.
    fn held(&self) -> Vec<Report> {
        self.order
            .values()
            .map(|key| Report::Unreadable(self.seen[key].1.clone()))
            .collect()
    }

    /// The spaces with a report waiting for a key or a root.
    pub(crate) fn pending_spaces(&self) -> BTreeSet<SpaceAddress> {
        self.seen
            .keys()
            .filter(|key| {
                key.id.is_none()
                    && matches!(
                        key.code,
                        UnreadableCode::KeyPending | UnreadableCode::SpacePending
                    )
            })
            .filter_map(|key| key.space.clone())
            .collect()
    }

    fn listeners(&self) -> Vec<Listener> {
        self.listeners.clone()
    }

    /// Forgets which missing versions of `space` were told, so a version
    /// still missing after the space's keys changed is told again.
    fn forget_missing_keys(&mut self, space: &SpaceAddress) {
        let of_space = format!(":{}:{}:", space.scope_id, space.identifier);
        self.event_order.retain(|key| {
            if key.starts_with("missing-key:") && key.contains(&of_space) {
                self.events.remove(key);
                false
            } else {
                true
            }
        });
    }

    /// Forgets every report and event, keeping the listeners, and returns
    /// the withdrawals of the held reports of a space.
    fn reset(&mut self) -> Vec<Report> {
        let listeners = std::mem::take(&mut self.listeners);
        let old = std::mem::replace(
            self,
            Self {
                listeners,
                ..Default::default()
            },
        );
        old.order
            .into_values()
            .filter_map(|key| {
                Some(Report::Withdrawn {
                    space: db_address(&key.space?),
                    table: key.table,
                    id: key.id,
                    column: key.column,
                    code: key.code,
                })
            })
            .collect()
    }

    /// Forgets the reports of `space`, per space and per row, with one of
    /// `codes`, keeping the space report for an incomplete equality query.
    fn withdraw(
        &mut self,
        space: &SpaceAddress,
        codes: &[UnreadableCode],
        incomplete: Option<UnreadableCode>,
    ) -> Vec<Report> {
        let gone: Vec<ReportKey> = self
            .seen
            .keys()
            .filter(|key| {
                key.space.as_ref() == Some(space)
                    && codes.contains(&key.code)
                    && (key.id.is_some() || Some(key.code) != incomplete)
            })
            .cloned()
            .collect();
        let mut out = Vec::new();
        for key in gone {
            if let Some((tick, _)) = self.seen.remove(&key) {
                self.order.remove(&tick);
            }
            out.push(Report::Withdrawn {
                table: key.table,
                id: key.id,
                column: key.column,
                space: db_address(space),
                code: key.code,
            });
        }
        out
    }
}

/// One encrypted table: its entry and how each encrypted column is
/// encoded.
#[derive(Debug, Clone)]
pub(crate) struct TablePlan {
    pub(crate) entry: EncryptionEntry,
    pub(crate) columns: BTreeMap<String, ColumnCodec>,
}

impl TablePlan {
    /// Whether rows of this table are their own spaces.
    pub(crate) fn self_space(&self) -> bool {
        self.entry.space == "id"
    }
}

/// Jazz's catalogue identities of the declared tables and encrypted
/// columns, which every cell context names (protocol §4.1).
#[derive(Debug, Clone, Default)]
pub(crate) struct Catalogue {
    tables: BTreeMap<String, String>,
    pub(crate) table_names: BTreeMap<String, String>,
    columns: BTreeMap<(String, String), String>,
    /// Per declared table, the encrypted columns a migration added to rows
    /// stored before them: those rows hold no equality token for them.
    lens_added: BTreeMap<String, BTreeSet<String>>,
}

/// The error of a read or write before the identities are known.
pub(crate) fn not_observed() -> jazz::db::Error {
    jazz::db::Error::new(
        ErrorCode::NotObserved,
        "encrypted tables cannot be read or written before this client has synced their \
         catalogue identities once",
    )
}

impl Catalogue {
    /// The identities of every declared table, space table and encrypted
    /// column, or `None` while the database has not observed them.
    pub(crate) async fn resolve(
        db: &Db,
        plans: &BTreeMap<String, TablePlan>,
    ) -> Result<Option<Self>, ClientError> {
        fn known<T>(
            found: Result<Option<T>, jazz::db::Error>,
            what: &str,
        ) -> Result<Option<T>, ClientError> {
            match found {
                Ok(Some(id)) => Ok(Some(id)),
                Ok(None) => Err(ClientError::Unsupported(format!(
                    "the encryption declarations name `{what}`, which the schema does not have"
                ))),
                Err(error) if error.code == ErrorCode::NotObserved => Ok(None),
                Err(error) => Err(error.into()),
            }
        }
        let Some(names) = db.table_names_by_identity().await? else {
            return Ok(None);
        };
        let mut catalogue = Self::default();
        for (identity, name) in names {
            let id = identity.0.to_string();
            catalogue.tables.insert(name.clone(), id.clone());
            catalogue.table_names.insert(id, name);
        }
        for (table, plan) in plans {
            for name in [table, &plan.entry.scope] {
                if !catalogue.tables.contains_key(name) {
                    return Err(ClientError::Unsupported(format!(
                        "the encryption declarations name `{name}`, which the schema does not have"
                    )));
                }
            }
            let added = db.lens_added_columns(table)?;
            catalogue.lens_added.insert(
                table.clone(),
                plan.columns
                    .keys()
                    .filter(|column| added.contains(*column))
                    .cloned()
                    .collect(),
            );
            for column in plan.columns.keys() {
                let Some(id) = known(
                    db.column_identity(table, column).await,
                    &format!("{table}.{column}"),
                )?
                else {
                    return Ok(None);
                };
                catalogue
                    .columns
                    .insert((table.clone(), column.clone()), id.0.to_string());
            }
        }
        Ok(Some(catalogue))
    }

    pub(crate) fn table(&self, table: &str) -> Result<&str, jazz::db::Error> {
        self.tables
            .get(table)
            .map(String::as_str)
            .ok_or_else(not_observed)
    }

    /// Whether a migration added encrypted `column` of `table` under rows
    /// stored before it.
    pub(crate) fn lens_added(&self, table: &str, column: &str) -> bool {
        self.lens_added
            .get(table)
            .is_some_and(|columns| columns.contains(column))
    }

    pub(crate) fn column(&self, table: &str, column: &str) -> Result<&str, jazz::db::Error> {
        self.columns
            .get(&(table.to_owned(), column.to_owned()))
            .map(String::as_str)
            .ok_or_else(not_observed)
    }
}

/// The keys and what decides how they are used.
#[derive(Debug, Default)]
pub(crate) struct KeyState {
    pub(crate) held: HeldKeys,
    /// The last successful acquisition's state and membership, for reads
    /// that still lack a key.
    pub(crate) space_reads: BTreeMap<SpaceAddress, (SpaceKeyState, bool)>,
    pub(crate) catalogue: Option<Catalogue>,
    /// Whether the client is online: offline, equality queries compute no
    /// tokens (protocol §4.5).
    pub(crate) online: bool,
    /// Whether the host has told the client the link's state
    /// ([`crate::E2eeClient::set_online`]) at least once, or noted that it
    /// reports it from here ([`crate::E2eeClient::note_link_reported`], a
    /// host whose first live link is not told): only then does
    /// going offline end a wait for the authority, so only then do the
    /// delivery pass's reads wait for it (see `Shared::authority_reads`).
    /// A host that never says keeps them answering from the replica once
    /// the link is gone.
    pub(crate) link_reported: bool,
    /// Spaces whose creation by this device was refused while the client
    /// runs (protocol §3.2).
    pub(crate) creation_refused: BTreeSet<SpaceAddress>,
    /// Spaces the last pass found to need rotation (protocol §3.5): the
    /// next encrypted write rotates them first. Each with the number of its
    /// mark (see [`KeyState::mark_pending`]), by which a rotation tells a
    /// mark set while it ran from the one it serves.
    pub(crate) rotation_pending: BTreeMap<SpaceAddress, u64>,
    /// The number of the last needs-rotation mark set.
    pub(crate) rotation_marks: u64,
    /// Spaces a pass of this runtime has evaluated the mark of since it
    /// opened and since this account's current epoch last changed. The mark
    /// lives only in memory: a removal another runtime made, on this device
    /// before a restart or on another device, marks a space here only
    /// through a pass. So the first online write to a space under a key
    /// other than a creation of this run runs one first, in an account that
    /// ever removed a device (protocol §3.5).
    pub(crate) rotation_evaluated: BTreeSet<SpaceAddress>,
    /// The account epoch `rotation_evaluated` was evaluated against: a
    /// verification that finds another one empties it.
    pub(crate) evaluated_epoch: Option<String>,
    /// Per space, whether any of its member accounts removed a device or
    /// was reset, as the last pass over it read them; `true` again when a
    /// member account changed since. A space whose members never did skips
    /// the read before a write: no removed device can hold its versions.
    pub(crate) space_removals: BTreeMap<SpaceAddress, bool>,
    /// Tables, by space, whose repair is not done: it was cut short, or the
    /// authority refused rows (this device may not update them). The natural
    /// moments go on with the first; they try the second again only under a
    /// connection context it was not refused under, and go on with the
    /// space's other tables. An explicit call always attempts (protocol
    /// §3.2).
    pub(crate) repairs: BTreeMap<(SpaceAddress, String), TableRepair>,
    /// Rewrites on their way whose outcome nobody waits for any more (the
    /// connection dropped, a step stopped for other work): the app is told
    /// once the authority accepted them.
    pub(crate) repairs_sent: Vec<SentRepair>,
    /// The space a repair runs in, or was cut short in, since the background
    /// pass last began a step.
    pub(crate) repair_running: Option<SpaceAddress>,
    /// The tables of `repairs` that the runtime handed to the background
    /// pass, with the context it did so under: once each.
    pub(crate) repair_queued: BTreeMap<(SpaceAddress, String), [u8; 32]>,
    /// Rotation attempts made during a host preparation (`Some` of its
    /// number), and grants that its next retry consumes when sealing (`None`).
    pub(crate) rotation_tried: BTreeSet<(Option<u64>, SpaceAddress)>,
    /// Spaces whose rotation by this device was refused while the client
    /// runs: no automatic rotation, and no evaluation of the mark.
    pub(crate) rotation_refused: BTreeSet<SpaceAddress>,
    /// Spaces whose delivery compaction by this device was refused while
    /// the client runs: the author's step after a pass stops compacting
    /// them; an explicit call always attempts.
    pub(crate) compaction_refused: BTreeSet<SpaceAddress>,
    /// For each space, the chain through the current version whose
    /// author's step completed while the client runs, as the step's last
    /// transaction read it, after a pass or after a rotation's deliveries
    /// were all sent: later passes skip the step until the space has a
    /// later current version or another chain, and a queued step is done
    /// once one completed at its rotation's version or a later one of the
    /// same chain. An explicit `compact` always runs. Skipping only saves
    /// reads: a racing or repeated step may still delete what the rule
    /// allows at its own transaction's cut.
    pub(crate) compacted_at: BTreeMap<SpaceAddress, ChainVersion>,
    /// For each space, how many times a committed batch of this device's
    /// rest made its author's step due again. A step records its
    /// completion only if this did not change while it ran: deliveries
    /// committed after its reads may let it delete more.
    pub(crate) author_step_resets: BTreeMap<SpaceAddress, u64>,
    /// Set once the store is wiped: nothing more is sealed or opened.
    pub(crate) closed: bool,
}

impl KeyState {
    pub(crate) fn mark_rotation(
        &mut self,
        address: &SpaceAddress,
        marked: bool,
        removals: Option<bool>,
    ) {
        if let Some(removals) = removals {
            self.rotation_evaluated.insert(address.clone());
            self.space_removals.insert(address.clone(), removals);
        }
        if marked {
            self.mark_pending(address);
        } else {
            self.rotation_pending.remove(address);
        }
    }

    /// Marks `address` as needing rotation, under a mark of its own: a
    /// rotation that began before it clears only the mark it began with,
    /// as this one may be about the version that rotation made.
    pub(crate) fn mark_pending(&mut self, address: &SpaceAddress) {
        self.rotation_marks += 1;
        self.rotation_pending
            .insert(address.clone(), self.rotation_marks);
    }

    pub(crate) fn missing_key_code(&self, space: &SpaceAddress) -> UnreadableCode {
        match self.space_reads.get(space) {
            Some((SpaceKeyState::Incomplete, _)) => UnreadableCode::UnsupportedFormat,
            Some((_, false)) => UnreadableCode::KeyUnavailable,
            Some((SpaceKeyState::NoRoot, true)) => UnreadableCode::SpacePending,
            _ => UnreadableCode::KeyPending,
        }
    }

    pub(crate) fn incomplete_query_code(&self, space: &SpaceAddress) -> UnreadableCode {
        match self.space_reads.get(space) {
            Some((_, false)) => UnreadableCode::KeyUnavailable,
            _ => UnreadableCode::KeyPending,
        }
    }

    /// The author's step of `space` as a step starting now sees it: pass
    /// it to [`KeyState::record_author_step`] once the step completes.
    pub(crate) fn author_step_seen(&self, space: &SpaceAddress) -> u64 {
        self.author_step_resets.get(space).copied().unwrap_or(0)
    }

    /// Whether a step of `space` completed at `version` or at a later
    /// version of its chain.
    pub(crate) fn author_step_covers(&self, space: &SpaceAddress, version: &ChainVersion) -> bool {
        self.compacted_at
            .get(space)
            .is_some_and(|done| done.covers(version))
    }

    /// A batch of this device's rest of the rotation to `version` (`None`:
    /// not known) committed deliveries: a step completed at that version or
    /// a later one of its chain no longer counts, and a step running now
    /// records nothing.
    pub(crate) fn reset_author_step(
        &mut self,
        space: &SpaceAddress,
        version: Option<&ChainVersion>,
    ) {
        if version.is_none_or(|version| self.author_step_covers(space, version)) {
            self.compacted_at.remove(space);
        }
        *self.author_step_resets.entry(space.clone()).or_default() += 1;
    }

    /// Records a step of `space` that completed at `current`, the version
    /// its last transaction read, if nothing reset the step since `seen`
    /// ([`KeyState::author_step_seen`]) and no step completed at it or a
    /// later version of its chain meanwhile.
    pub(crate) fn record_author_step(
        &mut self,
        space: &SpaceAddress,
        seen: u64,
        current: ChainVersion,
    ) {
        if self.author_step_seen(space) == seen && !self.author_step_covers(space, &current) {
            self.compacted_at.insert(space.clone(), current);
        }
    }

    /// Missing evidence about this space requires a read, including on a
    /// device that first encountered another member during this run.
    pub(crate) fn needs_evaluation(&self, address: &SpaceAddress) -> bool {
        if self.rotation_refused.contains(address) || self.rotation_evaluated.contains(address) {
            return false;
        }
        self.space_removals.get(address).copied().unwrap_or(true)
    }
}

/// The account rows needed by one space's last authenticated pass.
#[derive(Default, Clone)]
pub(crate) struct WatchedMembers {
    pub version: Option<jazz_e2ee::protocol::space::members::CurrentVersion>,
    pub members: BTreeSet<String>,
    pub holders: BTreeSet<String>,
    pub waiting: BTreeSet<String>,
}

/// A removal delta names only a row ID. Remember the owner of each visible
/// row so changes can be routed to the accounts or spaces they affect.
pub(crate) struct WatchedRows<K> {
    pub stream: jazz::db::SubscriptionStream,
    pub rows: BTreeMap<RowUuid, (K, jazz::db::Pos)>,
    /// The next delta is the stream's opening, kept as the rows already
    /// seen rather than reported as changes.
    baseline: bool,
    /// Keep the rows of a baseline opening for [`Self::opening`].
    keep_opening: bool,
    /// The rows of the baseline opening, kept until forgotten.
    opening: Option<Vec<jazz::db::CurrentRow>>,
    /// The stream ended (rejected or closed).
    ended: bool,
    /// What [`Self::take_in`] took off the stream and [`Self::changes`]
    /// has not returned yet.
    taken: (BTreeSet<K>, bool),
}

impl<K: Ord + Clone> WatchedRows<K> {
    pub fn new(stream: jazz::db::SubscriptionStream) -> Self {
        Self {
            stream,
            rows: BTreeMap::new(),
            baseline: false,
            keep_opening: false,
            opening: None,
            ended: false,
            taken: (BTreeSet::new(), false),
        }
    }

    /// A stream whose opening is a baseline: the rows it opens with are
    /// not changes, only what later deltas add, update or remove is.
    pub fn from_baseline(stream: jazz::db::SubscriptionStream) -> Self {
        Self {
            baseline: true,
            ..Self::new(stream)
        }
    }

    /// A baseline stream whose opening's rows are kept: what the opening
    /// holds is not a change, but may still need work the caller does
    /// once (see [`Self::opening`]).
    pub fn from_baseline_keeping_opening(stream: jazz::db::SubscriptionStream) -> Self {
        Self {
            keep_opening: true,
            ..Self::from_baseline(stream)
        }
    }

    /// The rows the baseline opening held, once [`Self::changes`] read it
    /// (none when the opening was not a baseline, so its rows were
    /// changes, or the stream ended without one); `None` while the opening
    /// has not been read yet. A browser tab's opening comes from its
    /// worker some turns after the stream opens.
    pub fn opening(&self) -> Option<&[jazz::db::CurrentRow]> {
        if self.baseline && !self.ended {
            return None;
        }
        Some(self.opening.as_deref().unwrap_or_default())
    }

    /// Drops the kept opening: the caller did its work.
    pub fn forget_opening(&mut self) {
        self.keep_opening = false;
        self.opening = None;
    }

    /// The changed owners, and whether this stream must be opened again.
    pub fn changes(
        &mut self,
        owner: impl Fn(&jazz::db::CurrentRow) -> Option<K>,
    ) -> (BTreeSet<K>, bool) {
        self.take_in(owner);
        std::mem::take(&mut self.taken)
    }

    /// Takes in what the stream has now, for the next [`Self::changes`].
    /// Whether that has something to return.
    pub fn take_in(&mut self, owner: impl Fn(&jazz::db::CurrentRow) -> Option<K>) -> bool {
        use jazz::db::SubscriptionEvent;
        let (mut changed, mut closed) = std::mem::take(&mut self.taken);
        while let Some(event) = self.stream.try_next_event() {
            match event {
                SubscriptionEvent::Delta {
                    added,
                    updated,
                    removed,
                    reset,
                    coalesced,
                    ..
                } => {
                    // A coalesced opening also stands for the deltas that
                    // followed it, which the reader fell too far behind to
                    // be told one by one: not a baseline, so its rows are
                    // changes, as every row was before baselines.
                    if std::mem::take(&mut self.baseline) && !coalesced {
                        let opened: Vec<_> = added
                            .into_iter()
                            .chain(updated)
                            .map(|row| row.row)
                            .collect();
                        self.rows = opened
                            .iter()
                            .filter_map(|row| Some((row.row_uuid(), (owner(row)?, row.seq()))))
                            .collect();
                        if self.keep_opening {
                            self.opening = Some(opened);
                        }
                        continue;
                    }
                    let mut previous = if reset {
                        std::mem::take(&mut self.rows)
                    } else {
                        BTreeMap::new()
                    };
                    for row in added.into_iter().chain(updated) {
                        if let Some(key) = owner(&row) {
                            let entry = (key, row.seq());
                            let before = if reset {
                                previous.remove(&row.row_uuid())
                            } else {
                                self.rows.remove(&row.row_uuid())
                            };
                            if !reset || before.as_ref() != Some(&entry) {
                                changed.insert(entry.0.clone());
                                changed.extend(before.map(|(key, _)| key));
                            }
                            self.rows.insert(row.row_uuid(), entry);
                        }
                    }
                    changed.extend(previous.into_values().map(|(key, _)| key));
                    for row in removed {
                        changed.extend(self.rows.remove(&row.row_uuid).map(|(key, _)| key));
                    }
                }
                SubscriptionEvent::Rejected { .. } | SubscriptionEvent::Closed => {
                    closed = true;
                    self.ended = true;
                }
            }
        }
        let any = closed || !changed.is_empty();
        self.taken = (changed, closed);
        any
    }
}

pub(crate) fn row_space(row: &jazz::db::CurrentRow) -> Option<SpaceAddress> {
    match (row.cell("scopeId"), row.cell("identifier")) {
        (Some(jazz::records::Value::Uuid(scope)), Some(jazz::records::Value::Uuid(id))) => {
            Some(SpaceAddress {
                scope_id: scope.to_string(),
                identifier: id.to_string(),
            })
        }
        _ => None,
    }
}
pub(crate) struct AccountStream {
    pub accounts: BTreeSet<String>,
    pub rows: WatchedRows<String>,
}

#[derive(Default)]
pub(crate) struct MemberWatch {
    pub space_streams: Vec<(&'static str, WatchedRows<SpaceAddress>)>,
    pub covered: BTreeSet<SpaceAddress>,
    pub subscribed: BTreeSet<SpaceAddress>,
    #[cfg(any(test, feature = "testing"))]
    pub last_check_rows: usize,
    #[cfg(any(test, feature = "testing"))]
    pub delivery_reads: (usize, usize, usize),
    #[cfg(any(test, feature = "testing"))]
    pub public_account_reads: usize,
    #[cfg(any(test, feature = "testing"))]
    pub chain_reads: usize,
    #[cfg(any(test, feature = "testing"))]
    pub delivery_mark_checks: usize,
    #[cfg(any(test, feature = "testing"))]
    pub delivery_chain_replays: usize,
    pub streams: BTreeMap<&'static str, AccountStream>,
    pub spaces: BTreeMap<SpaceAddress, WatchedMembers>,
    pub changed: BTreeSet<SpaceAddress>,
    /// Rotations this device made with deliveries still to send, including
    /// in unwatched spaces (protocol §3.5).
    pub pending_deliveries: BTreeMap<SpaceAddress, PendingRotation>,
    /// Spaces whose members this client changed, kept until a pass over
    /// the space succeeds with its root accepted (protocol §3.4): a pass
    /// that ran before the authority accepted the root, or that failed, is
    /// tried again after [`crate::spaces::retry_delay`]; one that wrote its
    /// most batches with members left is tried again at once.
    pub member_passes: BTreeMap<SpaceAddress, PendingPass>,
    /// The last [`PendingPass::queued`] given out.
    pub member_pass_seq: u64,
    /// The last [`PendingRotation::sending`] claim given out.
    pub rest_claims: u64,
    /// Spaces whose members a failed attempt left unserved, for the
    /// runtime's background pass, which retries each with a back-off and
    /// never gives up (protocol §3.4): the rest of a rotation of this
    /// device that gave up, a pass a sync ran that failed, a failed pass
    /// after a member removal this client wrote, and the passes over a
    /// space whose members this client changed that gave up. The runtime
    /// takes them at each turn. `true` for a space whose keys a failed read
    /// left unacquired: its step acquires them first.
    pub background_requests: BTreeMap<SpaceAddress, bool>,
    /// Spaces whose last pass outside the watch (a reconnect pass, a
    /// background step or a pass the app called), or watch-driven pass over
    /// a space whose members this client did not change, wrote its most
    /// batches with members left, with how many it found lacking when it
    /// began. The
    /// runtime keeps each in its background pass, due again at once while
    /// each such pass finds fewer lacking than the one before (protocol
    /// §3.4). Taken by the runtime.
    pub capped_passes: BTreeMap<SpaceAddress, usize>,
    /// Spaces told `delivery-failed` in the current round: one sync and the
    /// startup or reconnect sweep that follows it.
    pub delivery_failures_told: BTreeSet<SpaceAddress>,
    /// While the session's background pass runs, over several turns of the
    /// loop, the round lasts until it ends: a space is told once.
    pub failure_round_held: bool,
    /// Tests: the next sync fails before it serves anything.
    #[cfg(any(test, feature = "testing"))]
    pub fail_next_sync: bool,
    /// Tests: how many of the next openings of the key watch fail.
    #[cfg(any(test, feature = "testing"))]
    pub fail_watch_opens: u32,
    /// Tests: how many of the next listings of the background pass's
    /// spaces fail.
    #[cfg(any(test, feature = "testing"))]
    pub fail_background_lists: u32,
    /// Tests: the background pass's steps wait forever.
    #[cfg(any(test, feature = "testing"))]
    pub hold_background: bool,
    /// Tests: the background pass's step of this space waits forever.
    #[cfg(any(test, feature = "testing"))]
    pub hold_background_space: Option<SpaceAddress>,
    /// Tests: a repair of this table finds rows not accepted yet.
    #[cfg(any(test, feature = "testing"))]
    pub repair_waits: Option<String>,
    /// Tests: the next repair transaction fails on the store.
    #[cfg(any(test, feature = "testing"))]
    pub fail_repair: bool,
    /// Tests: how many of the next delivery passes fail before they read.
    #[cfg(any(test, feature = "testing"))]
    pub fail_passes: u32,
    /// Tests: held-key documents are saved as clients before attestation
    /// at save time stored them, without their verification
    /// authenticator.
    #[cfg(any(test, feature = "testing"))]
    pub saves_unattested: bool,
    /// Tests: a delivery pass waits after its last read, before it settles
    /// the queue, while this is set.
    #[cfg(any(test, feature = "testing"))]
    pub hold_passes_after_read: bool,
    /// Tests: a pass is waiting there now.
    #[cfg(any(test, feature = "testing"))]
    pub pass_held: bool,
    /// Tests: a targeted pass over added members waits once it served its
    /// rows, before it settles them, while this is set.
    #[cfg(any(test, feature = "testing"))]
    pub hold_targeted_passes: bool,
    /// Tests: a targeted pass is waiting there now.
    #[cfg(any(test, feature = "testing"))]
    pub targeted_held: bool,
    /// Tests: a commit this client publishes waits for the authority's
    /// acceptance until this is unset, as when the acceptance has not
    /// arrived yet.
    #[cfg(any(test, feature = "testing"))]
    pub hold_confirmations: bool,
    /// Tests: a commit is waiting there now.
    #[cfg(any(test, feature = "testing"))]
    pub confirmation_held: bool,
    /// Tests: a delivery pass's author's step waits after the pass decided
    /// to run it, before its first transaction, while this is set.
    #[cfg(any(test, feature = "testing"))]
    pub hold_pass_author_steps: bool,
    /// Tests: a pass's author's step is waiting there now.
    #[cfg(any(test, feature = "testing"))]
    pub author_step_held: bool,
    /// Tests: the author's step a sync runs for a queued rotation waits
    /// before its first transaction, while this is set.
    #[cfg(any(test, feature = "testing"))]
    pub hold_queued_author_steps: bool,
    /// Tests: a queued rotation's author's step is waiting there now.
    #[cfg(any(test, feature = "testing"))]
    pub queued_author_step_held: bool,
    /// Tests: the held clock moves on by this right after the next failed
    /// pass over a space whose members this client changed, or failed
    /// attempt at the rest of a rotation, as when the rest of its turn
    /// outlasts the retry's wait.
    #[cfg(any(test, feature = "testing"))]
    pub outlast_retry_wait: Option<std::time::Duration>,
    /// Tests: the most batches one delivery pass writes, and the most
    /// deliveries in each, in place of the release's bounds.
    #[cfg(any(test, feature = "testing"))]
    pub pass_limits: Option<(usize, usize)>,
    /// Tests: how many of the next completions of another device's removal
    /// request are refused before they read, and how many were attempted.
    #[cfg(any(test, feature = "testing"))]
    pub refuse_removal_completions: (u32, u32),
    /// Tests: the devices whose removal requests completions were
    /// attempted for, in order.
    #[cfg(any(test, feature = "testing"))]
    pub removal_completion_devices: Vec<String>,
    /// Tests: a call completing removal requests fails its next account
    /// read, once, when it has this many outcomes.
    #[cfg(any(test, feature = "testing"))]
    pub fail_removal_read_after: Option<usize>,
    /// Tests: how many deliveries each batch of the targeted passes over
    /// added members wrote, in order.
    #[cfg(any(test, feature = "testing"))]
    pub targeted_batches: Vec<usize>,
    /// Tests: the bound of the member-change queue, in place of
    /// [`MAX_REPORTS`].
    #[cfg(any(test, feature = "testing"))]
    pub member_queue_bound: Option<usize>,
    /// Tests: the most recipients a rotation's own batch delivers to; the
    /// others are left to its rest, in order.
    #[cfg(any(test, feature = "testing"))]
    pub rotation_first_batch: Option<usize>,
    /// Tests: the next rotation is past its deadline once it has staged
    /// its rows, before it publishes them.
    #[cfg(any(test, feature = "testing"))]
    pub expire_next_rotation: bool,
    /// Tests: a pass's deliveries are dropped instead of published, as a
    /// server that hides them would make them look.
    #[cfg(any(test, feature = "testing"))]
    pub hide_pass_writes: bool,
    /// Tests: how many of the next full acquisitions fail.
    #[cfg(any(test, feature = "testing"))]
    pub fail_acquisitions: u32,
    /// Tests: a held-chain record fails before it is sealed, as a failed
    /// signature would.
    #[cfg(any(test, feature = "testing"))]
    pub fail_record_seals: bool,
    /// Tests: rewrites what the server shows of space roots and successors.
    #[cfg(any(test, feature = "testing"))]
    pub server_view: Option<std::rc::Rc<ServerView>>,
    /// Tests: an account whose device keys no read shows.
    #[cfg(any(test, feature = "testing"))]
    pub keys_not_shown_of: Option<String>,
    /// Tests: how chains were read.
    #[cfg(any(test, feature = "testing"))]
    pub chain_read_counts: ChainReadCounts,
    /// Tests: how many of the next batches of a rotation's rest fail, after
    /// their read.
    #[cfg(any(test, feature = "testing"))]
    pub fail_rotation_batches: u32,
    /// Tests: how many of the next batches of a rotation's rest find, after
    /// their read, that this device can no longer serve it.
    #[cfg(any(test, feature = "testing"))]
    pub leave_rotation_batches: u32,
    /// Tests: batches of a rotation's rest wait after their transaction.
    #[cfg(any(test, feature = "testing"))]
    pub hold_rotation_batches: bool,
    /// Tests: a batch of a rotation's rest is waiting.
    #[cfg(any(test, feature = "testing"))]
    pub rotation_batch_held: bool,
    /// Tests: the full acquisitions and passes run, in order, each with
    /// its space.
    #[cfg(any(test, feature = "testing"))]
    pub work: Vec<(&'static str, SpaceAddress)>,
    pub by_account: BTreeMap<(&'static str, String), BTreeSet<SpaceAddress>>,
    /// What [`Self::by_account`] was last built from: each watched space
    /// with its members, holders and waiting accounts. A refresh whose
    /// watched spaces and accounts are the same keeps it as built.
    pub by_account_inputs: Option<BTreeMap<SpaceAddress, WatchedAccounts>>,
    /// The accounts of [`Self::by_account`], one set per watched account
    /// table, in the order of the account watch's tables.
    pub accounts_by_table: std::rc::Rc<[BTreeSet<String>; 3]>,
}

/// A watched space's members, holders and waiting accounts, as
/// [`WatchedMembers`] keeps them.
pub(crate) type WatchedAccounts = [BTreeSet<String>; 3];

impl WatchedMembers {
    /// Its members, holders and waiting accounts, in that order.
    pub(crate) fn accounts(&self) -> [&BTreeSet<String>; 3] {
        [&self.members, &self.holders, &self.waiting]
    }
}

/// Tests: rewrites the roots and successors a read returns.
#[cfg(any(test, feature = "testing"))]
pub type ServerView = dyn Fn(
    &mut Vec<jazz_e2ee::protocol::Accepted<jazz_e2ee::protocol::records::space::SpaceRoot>>,
    &mut Vec<jazz_e2ee::protocol::Accepted<jazz_e2ee::protocol::records::space::SpaceSuccessor>>,
);

/// Tests: how a runtime read space chains.
#[cfg(any(test, feature = "testing"))]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ChainReadCounts {
    /// Chains resumed from a verified prefix.
    pub resumed: usize,
    /// Chains replayed from every successor.
    pub replayed: usize,
    /// Successor rows read.
    pub successor_rows: usize,
    /// Held-chain records written.
    pub records_written: usize,
}

/// The rest of a rotation this device made: the members it still delivers
/// the new version to, each whether or not a delivery to it exists, since
/// another member's delivery may not open (protocol §3.5).
#[derive(Debug, Default, Clone)]
pub(crate) struct PendingRotation {
    /// The epoch of the version this rest delivers: which rotation it
    /// belongs to, so that a batch of an older rotation, finishing after a
    /// newer one replaced its rest, does not drain the newer one.
    pub epoch_id: String,
    /// The depth of that version in the space's chain (root = 0): a rest is
    /// never replaced by an older rotation's, stored after a newer one's.
    pub depth: usize,
    /// Members not yet delivered to, in the rotation's order.
    pub accounts: Vec<String>,
    /// Failed attempts in a row, offline attempts not counted.
    pub failures: u32,
    /// No attempt before this, after a failure.
    pub retry_at: Option<web_time::Instant>,
    /// The rotation's version: its author's step is done only once a step
    /// completed at it or at a later version of the same chain. `None`
    /// when not known: no completion counts.
    pub version: Option<ChainVersion>,
    /// The claim of the finisher whose batch of this rest is in flight
    /// (see [`MemberWatch::rest_claims`]): no other finisher sends a batch
    /// of it meanwhile, since that batch's members are taken off the rest
    /// only once it has committed.
    pub sending: Option<u64>,
}

/// A version of a space by identity: the root of its chain and the epoch
/// of every version from the root through it. Depth orders versions only
/// within one chain: another root, or another branch of a fork, at the
/// same depth is another version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ChainVersion {
    /// The root record's ID.
    pub root: String,
    /// The epochs, root first, through this version.
    pub epochs: Vec<String>,
}

impl ChainVersion {
    /// `chain`'s current version.
    pub fn current(
        chain: &jazz_e2ee::protocol::space::SpaceChain,
    ) -> Result<Self, jazz_e2ee::protocol::ProtocolError> {
        chain.current()?;
        Ok(Self {
            root: chain.root.row.id.clone(),
            epochs: chain
                .versions
                .iter()
                .map(|version| version.epoch_id.clone())
                .collect(),
        })
    }

    /// Whether this is `version` or a later version of its chain.
    pub fn covers(&self, version: &ChainVersion) -> bool {
        self.root == version.root && self.epochs.starts_with(&version.epochs)
    }
}

/// A space whose members this client changed, waiting for a pass over it
/// that succeeds with its root accepted (protocol §3.4).
#[derive(Debug, Default)]
pub(crate) struct PendingPass {
    /// When the change was queued, in the order of
    /// [`MemberWatch::member_pass_seq`]: only a pass that began after it
    /// can serve it.
    pub queued: u64,
    /// Failed or premature passes in a row, offline attempts not counted.
    pub failures: u32,
    /// No attempt before this, after a failed or premature pass.
    pub retry_at: Option<web_time::Instant>,
    /// The last pass served part of the space: the runtime owes it a turn
    /// now. Taken by the runtime at the end of the turn that asks for it.
    pub wake: bool,
    /// How many members the last pass that served part of the space found
    /// lacking when it began: the next must find fewer to go on at once.
    pub lacking: Option<usize>,
    /// The app waits for the key delivery to members this client added,
    /// whose rows reached the authority: a pass that began before then and
    /// ran too early (before the space's root was accepted) is tried again
    /// at once, not after its retry wait, and not counted as a failure.
    pub hurried: bool,
}

impl MemberWatch {
    /// After a gap, the next write must check the authority even if a
    /// live subscription will eventually catch up.
    pub(crate) fn invalidate_rotation_checks(&mut self, keys: &mut KeyState) {
        for (space, deps) in &mut self.spaces {
            deps.version = None;
            keys.rotation_evaluated.remove(space);
            keys.space_removals.remove(space);
        }
    }

    /// A closed stream must be reopened and its spaces checked again.
    pub(crate) fn invalidate_coverage(&mut self, keys: &mut KeyState) {
        self.covered.clear();
        self.invalidate_rotation_checks(keys);
        self.changed.extend(self.spaces.keys().cloned());
    }
}

/// This device's creations of spaces in this run (protocol §3.2, §5.4).
#[derive(Default)]
pub(crate) struct Creations {
    /// Roots prepared, with their keys held `unpublished`, that the next
    /// write to their space stages.
    pub(crate) prepared: BTreeMap<SpaceAddress, SpaceRoot>,
    /// Roots staged in this run whose transaction may not have committed
    /// yet: a root absent from the store is not yet known to be lost.
    pub(crate) staged: BTreeSet<String>,
    /// Refusals of transactions that carried a root whose key is not settled
    /// yet: no write is sealed under that key.
    pub(crate) refused: BTreeMap<String, jazz::db::Error>,
    /// Staged roots the database dropped (their write or transaction
    /// failed): the next write abandons them before anything seals under
    /// their keys.
    pub(crate) dropped: BTreeSet<String>,
    /// Roots committed alone whose first write is not sealed yet: a wait
    /// for that write also waits for the space's members.
    pub(crate) alone: BTreeSet<String>,
    /// Spaces a new row was refused for since this device holds no key: it
    /// gets one made here, before the authority is asked for the space's.
    pub(crate) for_rows: BTreeSet<SpaceAddress>,
}

/// What decides whether a commit goes up yet (protocol §5.4).
#[derive(Default)]
pub(crate) struct Uploads {
    /// In a test build, until the runtime's loop runs: a test may never run
    /// one, and nothing would settle a key its commits wait for, so only those under a key
    /// known to have lost wait. A commit of a real client waits for the
    /// loop to start.
    pub(crate) loopless: bool,
    /// Writes as a client did before commits waited for their key: the
    /// first carries the root, and none is held.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) older: bool,
    /// How many of the next times a commit is sealed again fail.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fail_reseals: u32,
    /// Roots another tab may have made, and since when the authority shows
    /// none of them (see `E2eeClient::stop_waiting_for`).
    pub(crate) absent_since: BTreeMap<String, web_time::Instant>,
    /// Spaces and their newest versions this device holds, as the authority
    /// last showed that another current member holds them too, or that no
    /// other can be sent them yet. Forgotten with every change of who may.
    pub(crate) shared: BTreeMap<SpaceAddress, BTreeSet<String>>,
    /// The members of a space as the authority last showed them.
    pub(crate) members_seen: BTreeMap<SpaceAddress, BTreeSet<String>>,
    /// How often one of [`Self::shared`] was forgotten: a check that began
    /// before that shows nothing.
    pub(crate) unshared: u64,
    /// Whether a commit names a key this runtime does not hold and has not
    /// looked for in the private store since: another tab of this device may
    /// have made it.
    pub(crate) unsought: bool,
    /// Those it did look for, by epoch or root.
    pub(crate) sought: BTreeSet<String>,
    /// Spaces a commit waits for, that the runtime has not looked at since.
    pub(crate) requests: BTreeSet<SpaceAddress>,
    /// What commits wait for, by space and root: each asks once.
    pub(crate) waiting: BTreeSet<(SpaceAddress, String, WaitsFor)>,
    /// Spaces the authority last showed without this account's member row, and
    /// the rows whose commits waited for the space's key when that read began.
    /// It says nothing about a later commit: the account may be back.
    pub(crate) lost: BTreeMap<SpaceAddress, BTreeSet<[u8; 16]>>,
    /// Roots of this device whose fate the authority does not tell, since the
    /// account is no member of their space: it shows roots to members only.
    pub(crate) untold: BTreeSet<String>,
    /// The rows of commits that wait for the key of a space.
    pub(crate) asking: BTreeMap<SpaceAddress, BTreeSet<[u8; 16]>>,
    /// How often the connection came or went: what the authority showed over
    /// an earlier one may have changed since.
    pub(crate) link: u64,
    /// Roots of this device that may go up over this connection: it looked
    /// for others over it, since it made them or right before.
    pub(crate) looked: BTreeSet<String>,
    /// Roots of this device that wait for that look, by space.
    pub(crate) unlooked: BTreeMap<SpaceAddress, BTreeSet<String>>,
    /// Those of them whose commit may have reached the authority before.
    pub(crate) may_have_gone: BTreeSet<String>,
    /// Those of them whose commit also has rows sealed under them.
    pub(crate) with_rows: BTreeSet<String>,
    /// Roots of this device that lost while their commit waited, and go up
    /// with it.
    pub(crate) lost_roots: BTreeMap<SpaceAddress, BTreeSet<String>>,
    /// Member rows a read of their space left out, by ID: their commit was
    /// held back, so the authority had not seen them.
    pub(crate) members: BTreeMap<RowUuid, SpaceAddress>,
    /// Spaces of such rows that were accepted since: the member lacks the key.
    pub(crate) members_went: BTreeSet<SpaceAddress>,
    /// The members whose roots of a space could not be checked at the last
    /// read of it, while it has no other.
    pub(crate) unchecked: BTreeMap<SpaceAddress, BTreeSet<String>>,
    /// Spaces whose root, which this device took for the space's before, the
    /// last pass could not check, and its maker if a member.
    pub(crate) unchecked_in_use: BTreeMap<SpaceAddress, BTreeSet<String>>,
    /// The rows whose commits waited when a rotation of their space was tried
    /// and failed: those go under the current version, as a write does
    /// (protocol §3.5). A later one has it tried again.
    pub(crate) rotation_failed: BTreeMap<SpaceAddress, BTreeSet<[u8; 16]>>,
    /// New rows this runtime stored itself: it knew then of no member change
    /// that calls for a check of the key, and hears of a later one. What it
    /// lets go up for another tab it checks each time.
    pub(crate) stored_here: BTreeSet<[u8; 16]>,
    /// New rows whose space's key was checked since they were stored. A check
    /// lasts for later rows, of this tab or another, only where the space's
    /// members are watched.
    pub(crate) checked: BTreeMap<SpaceAddress, BTreeSet<[u8; 16]>>,
    /// New rows whose commits asked for such a check since the last one began.
    pub(crate) unproven: BTreeMap<SpaceAddress, BTreeSet<[u8; 16]>>,
}

/// What a root lacks before commits sealed under it may go up.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum WaitsFor {
    /// A look for another member's root, before it goes up itself.
    Look,
    /// Its fate.
    Fate,
    /// Another member that was sent its key.
    Member,
    /// It lost: a key of the space that others hold.
    Key,
    /// It lost, and the space's key may be one a removed member or device
    /// holds: a rotation.
    Rotation,
}

/// The newest version of the space that this device knows of.
pub(crate) fn newest_epoch(space: &jazz_e2ee::protocol::content::HeldSpace) -> Option<&str> {
    space.epoch_at(space.successors().len())
}

/// The event that commits wait for a key of `space`.
pub(crate) fn writes_wait_event(space: &SpaceAddress) -> String {
    format!("writes-wait:{}/{}", space.scope_id, space.identifier)
}

impl Uploads {
    /// Who may hold the key of `space`, or of every space, changed: whether
    /// another member does is asked again.
    pub(crate) fn forget_shared(&mut self, space: Option<&SpaceAddress>) {
        self.unshared += 1;
        match space {
            Some(space) => {
                self.shared.remove(space);
                self.rotation_failed.remove(space);
                self.checked.remove(space);
            }
            None => {
                self.shared.clear();
                self.rotation_failed.clear();
                self.checked.clear();
            }
        }
        // What waits for the answer asks again.
        let waiting = self.waiting.iter().filter(|(waits, _, what)| {
            *what == WaitsFor::Member && space.is_none_or(|space| space == waits)
        });
        let asks: BTreeSet<_> = waiting.map(|(space, ..)| space.clone()).collect();
        for space in &asks {
            self.request(space);
        }
    }

    /// A commit under root `root` of `space` waits for `what`: the runtime
    /// looks at the space, once for each.
    pub(crate) fn wait(&mut self, space: &SpaceAddress, root: &str, what: WaitsFor) {
        let waits = (space.clone(), root.to_owned(), what);
        if self.waiting.insert(waits) {
            self.request(space);
        }
    }

    /// Whether the key of `space` was checked since all of `rows` were stored.
    /// Asked about, they are part of the next check too.
    pub(crate) fn checked_for(&mut self, space: &SpaceAddress, rows: &BTreeSet<[u8; 16]>) -> bool {
        let unproven = self.unproven.entry(space.clone()).or_default();
        unproven.extend(rows);
        (self.checked.get(space)).is_some_and(|checked| rows.is_subset(checked))
    }

    /// Whether a rotation of `space` failed since all of `rows` were stored.
    /// If not, they are part of the next try.
    pub(crate) fn rotation_failed_for(
        &mut self,
        space: &SpaceAddress,
        rows: &BTreeSet<[u8; 16]>,
    ) -> bool {
        self.unproven.entry(space.clone()).or_default().extend(rows);
        (self.rotation_failed.get(space)).is_some_and(|failed| rows.is_subset(failed))
    }

    /// Whether commits wait for `space`, whatever for.
    pub(crate) fn awaits_any(&self, space: &SpaceAddress) -> bool {
        self.waiting.iter().any(|(waits, ..)| waits == space)
    }

    /// Whether commits wait to hear that another member holds the key of
    /// `space`.
    pub(crate) fn awaits_member(&self, space: &SpaceAddress) -> bool {
        (self.waiting.iter()).any(|(waits, _, what)| waits == space && *what == WaitsFor::Member)
    }

    /// Whether the authority showed `space` without this account's member row
    /// after the commit that writes `rows` began to wait. If it did before,
    /// the space is read again; `None` if it last showed the row, or was not
    /// asked.
    pub(crate) fn refused_in(
        &mut self,
        space: &SpaceAddress,
        root: &str,
        rows: BTreeSet<[u8; 16]>,
    ) -> Option<bool> {
        let lost = self.lost.get_mut(space);
        if let Some(lost) = lost
            && (self.loopless || rows.is_subset(lost))
        {
            // A later commit to the same rows asks for itself.
            lost.retain(|row| !rows.contains(row));
            return Some(true);
        }
        self.asking.entry(space.clone()).or_default().extend(rows);
        if !self.lost.contains_key(space) {
            return None;
        }
        self.wait(space, root, WaitsFor::Key);
        Some(false)
    }

    /// A read of `space` that began when the commits of `asked` waited showed
    /// whether this account is a `member`.
    pub(crate) fn showed_member(
        &mut self,
        space: &SpaceAddress,
        member: bool,
        asked: BTreeSet<[u8; 16]>,
    ) {
        if member {
            self.lost.remove(space);
            self.asking.remove(space);
            return;
        }
        if let Some(asking) = self.asking.get_mut(space) {
            asking.retain(|row| !asked.contains(row));
        }
        self.lost.insert(space.clone(), asked);
        // Commits stored since ask again.
        (self.waiting).retain(|(waits, _, what)| waits != space || *what != WaitsFor::Key);
    }

    /// The connection came or went. While it was gone, others may have made
    /// a root: one that was looked for before is looked for again.
    pub(crate) fn link_changed(&mut self) {
        self.link += 1;
        self.looked.clear();
        self.waiting.retain(|(.., what)| *what != WaitsFor::Look);
    }

    /// Whether commits wait for a key of `space` that others hold.
    pub(crate) fn awaits_key(&self, space: &SpaceAddress) -> bool {
        self.waiting
            .iter()
            .any(|(waits, _, what)| waits == space && *what == WaitsFor::Key)
    }

    /// The spaces commits wait for a key of that others hold. Their members
    /// are watched: this account may be removed meanwhile.
    pub(crate) fn awaiting_key(&self) -> impl Iterator<Item = &SpaceAddress> {
        (self.waiting.iter())
            .filter(|(.., what)| *what == WaitsFor::Key)
            .map(|(space, ..)| space)
    }

    /// Whether commits wait for a rotation of `space`.
    pub(crate) fn awaits_rotation(&self, space: &SpaceAddress) -> bool {
        self.waiting
            .iter()
            .any(|(waits, _, what)| waits == space && *what == WaitsFor::Rotation)
    }

    /// Whether what commits wait for in `space` is under way: an answer of
    /// the authority, or this device's own delivery, not another member.
    pub(crate) fn settling(&self, space: &SpaceAddress) -> bool {
        !self.unchecked.contains_key(space) && !self.awaits_key(space)
    }

    /// A commit names `key`, by epoch or root, which this runtime does not
    /// hold: it looks in the private store, once.
    pub(crate) fn seek(&mut self, key: &str) {
        self.unsought |= self.sought.insert(key.to_owned());
    }

    /// `root` of `space` may be at the authority: a read of the space leaves
    /// it out no longer. Whether one did.
    pub(crate) fn went(&mut self, space: &SpaceAddress, root: &str) -> bool {
        let Some(roots) = self.unlooked.get_mut(space) else {
            return false;
        };
        let went = roots.remove(root);
        if roots.is_empty() {
            self.unlooked.remove(space);
        }
        // Asked about again, it waits for a new look.
        self.waiting
            .remove(&(space.clone(), root.to_owned(), WaitsFor::Look));
        went
    }

    /// Whether a root of this device for `space` waits for a look.
    pub(crate) fn root_waits(&self, space: &SpaceAddress) -> bool {
        self.unlooked.contains_key(space)
    }

    /// Has the runtime look at `space` in its next turn.
    pub(crate) fn request(&mut self, space: &SpaceAddress) {
        self.requests.insert(space.clone());
    }
}

/// The check of an account whose verified state a read dropped
/// (`E2eeClient::forget_account_on`). It ends with a check that succeeds,
/// whoever ran it: until then the runtime goes on checking.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum AccountCheck {
    /// None is owed.
    #[default]
    None,
    /// Dropped, and the runtime has not planned a check yet.
    Owed,
    /// The runtime checks at a time it has planned.
    Planned,
}

/// Everything the runtime and its hooks share.
pub(crate) struct Shared {
    pub(crate) registry: Registry,
    pub(crate) selected: MechanismConfig,
    pub(crate) domain: AppDomain,
    pub(crate) content: SharedDomain,
    pub(crate) account_id: String,
    pub(crate) plans: BTreeMap<String, TablePlan>,
    /// This device; `None` once the store is wiped, its secrets and
    /// approval nonce dropped (and zeroed) with it (§6.4).
    pub(crate) device: RefCell<Option<LocalDevice>>,
    pub(crate) keys: RefCell<KeyState>,
    pub(crate) random: RefCell<Box<dyn RandomSource>>,
    /// Reports waiting for the runtime to deliver them to listeners: a
    /// hook never calls out while the database is busy.
    pub(crate) outbox: RefCell<VecDeque<Report>>,
    /// The missing keys (table, space, version) the outbox holds a report
    /// of: one report each, however many rows or evictions name it.
    pub(crate) queued_missing: RefCell<BTreeSet<(String, SpaceAddress, String)>>,
    /// Test observation: every report a hook made since the test last
    /// took them, before delivery and de-duplication.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) taken: RefCell<VecDeque<Report>>,
    pub(crate) published: RefCell<Published>,
    pub(crate) creations: RefCell<Creations>,
    pub(crate) uploads: RefCell<Uploads>,
    /// Whether the account is to be verified again after a read dropped it.
    pub(crate) account_check: std::cell::Cell<AccountCheck>,
    /// Why a read dropped the account, until it is verified again.
    pub(crate) account_dropped: RefCell<Option<ClientError>>,
    /// Versions reads needed and did not hold, since the runtime last
    /// looked.
    pub(crate) missing: RefCell<VecDeque<Missing>>,
    /// The entries settles in flight took off `missing` (one per settle
    /// that holds it), until each settle ends: a waiting read whose rows
    /// they are waits for them rather than fetch again.
    pub(crate) settling: RefCell<Vec<Missing>>,
    /// The app's reads that wait for the server, in flight now
    /// ([`crate::waiting`]): the session's background pass yields to them
    /// as it does to the reads the runtime settles.
    pub(crate) waiting_reads: std::cell::Cell<usize>,
    /// Writes a read waited for as long as it may
    /// ([`crate::waiting`]): no later read waits for them.
    pub(crate) outwaited: RefCell<BTreeSet<jazz::tx::TxId>>,
    /// The serializable transactions whose ledger reads only the authority
    /// answers (a delivery pass's batches): what such a read answers is a
    /// claim about the authority's state, which the replica cannot make
    /// once the link is gone. Going offline ends their wait instead (see
    /// [`crate::E2eeClient::while_online`]).
    pub(crate) authority_reads: RefCell<BTreeSet<jazz::tools::OpenTransactionId>>,
    /// Spaces whose settle failed, until one succeeds: a space that keeps
    /// failing is not read again at every settle.
    pub(crate) settle_backoff: RefCell<BTreeMap<SpaceAddress, SettleBackoff>>,
    /// Member rows this client's writes staged, with their spaces and when,
    /// until the next pass after they commit serves the space (protocol
    /// §3.4), or until [`MEMBER_CHANGE_WAIT`] passes without the row: a write
    /// that was rejected or abandoned leaves no row to wait for.
    pub(crate) member_changes: RefCell<VecDeque<(RowUuid, SpaceAddress, web_time::Instant)>>,
    /// Member rows this client's writes deleted, with when, until their
    /// space's pass has run (protocol §3.4, §3.5): a removal's pass sets the
    /// needs-rotation mark, so the next write rotates first. While one is
    /// queued and the client is online, an encrypted write is held back
    /// (`NeedsKey`) until the queue is served. A deleted row the local store
    /// does not show after [`MEMBER_CHANGE_WAIT`] is dropped.
    pub(crate) member_removals: RefCell<VecDeque<(RowUuid, web_time::Instant)>>,
    /// Member rows this client's writes added, by row, until the key
    /// delivery to each added account settles, and the outcomes the app has
    /// not taken yet (see [`AddedMembers`]).
    pub(crate) added_members: RefCell<AddedMembers>,
    /// The system tables version of the app's schema, as
    /// `E2eeClient::prepare` last read it from the database: `None` before
    /// then, or when the schema has none. Only the test fixture's later
    /// table reads it.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) system_tables: std::cell::Cell<Option<usize>>,
    /// The runtime clock when a test holds it still (`None`: the
    /// real one), so a wait is stepped, not slept.
    pub(crate) held_clock: std::cell::Cell<Option<web_time::Instant>>,
    /// How far a test moved the running clock ahead
    /// ([`crate::E2eeClient::pass_settle_time`]).
    #[cfg(any(test, feature = "testing"))]
    pub(crate) passed: std::cell::Cell<std::time::Duration>,
    /// The runtime clock while the host drives the runtime.
    pub(crate) drive_clock: DriveClock,
    /// The app's `encryption.classicalKeys` stage as the core last sent
    /// it (protocol §2.13); `None` until it has: a core that predates the
    /// setting, which means `accept`.
    pub(crate) classical_keys: std::cell::Cell<Option<ClassicalKeys>>,
    /// The stricter stages the core lowered `classical_keys` from, oldest
    /// first, as it last sent them: records accepted while one was in
    /// force keep its rules (protocol §2.13).
    pub(crate) earlier_classical_keys:
        RefCell<Vec<jazz_e2ee::protocol::post_quantum::EarlierStage>>,
    /// The core's stage version (`Db::encryption_stage_version`) when
    /// `classical_keys` was last taken; `None` before it was.
    pub(crate) classical_keys_version: std::cell::Cell<Option<u64>>,
    /// What the repair read being polled now notes (protocol §3.2).
    pub(crate) repairable: Collector,
    /// The number the next host write preparation takes.
    pub(crate) next_write: std::cell::Cell<u64>,
    /// The watch of the watched spaces' member accounts.
    pub(crate) member_watch: RefCell<MemberWatch>,
    /// Writes keep member watches warm for 60 seconds. Open subscriptions
    /// retain their own interest independently. On the first write after
    /// expiry the runtime checks the authority before reusing a held key.
    pub(crate) written: RefCell<BTreeMap<SpaceAddress, web_time::Instant>>,
    /// Encrypted text merges (protocol §5.7): derived plaintexts, the
    /// merge budget, the mismatch check, and received annotations not yet
    /// kept in the private store.
    pub(crate) merges: RefCell<crate::merges::MergeState>,
    /// The steps waiting on the authority that end once this client is
    /// told it is offline (`E2eeClient::while_online`), each by its id:
    /// woken then, so a wait that began online does not outlast the link.
    /// A step takes its entry out when it ends.
    pub(crate) offline_waiters: RefCell<Vec<(u64, std::task::Waker)>>,
    /// The id the next of those steps takes.
    pub(crate) next_offline_waiter: std::cell::Cell<u64>,
}

impl Shared {
    /// Whether commits wait here for a settled key of their space.
    pub(crate) fn commits_wait(&self) -> bool {
        !self.uploads.borrow().loopless
    }

    pub(crate) fn members_seen(&self, space: &SpaceAddress, members: &BTreeSet<String>) {
        let mut uploads = self.uploads.borrow_mut();
        uploads.members_seen.insert(space.clone(), members.clone());
    }

    /// Whether no other current member is known to hold the newest key of
    /// `space`: rows sealed under it could be this account's alone (protocol
    /// §5.4). Nor is one while a member this client added is not accepted.
    pub(crate) fn unshared(
        &self,
        space: &jazz_e2ee::protocol::content::HeldSpace,
        uploads: &Uploads,
    ) -> bool {
        use jazz_e2ee::protocol::content::KeyMark;
        let address = space.address();
        let known = |epoch| (uploads.shared.get(address)).is_some_and(|all| all.contains(epoch));
        space.held().any(|(_, mark)| *mark == KeyMark::Published)
            && (!newest_epoch(space).is_some_and(known)
                || (self.member_changes.borrow().iter()).any(|(_, added, _)| added == address))
    }

    pub(crate) fn new(
        registry: Registry,
        selected: MechanismConfig,
        domain: AppDomain,
        account_id: String,
        plans: BTreeMap<String, TablePlan>,
        device: LocalDevice,
        random: Box<dyn RandomSource>,
    ) -> Self {
        Self {
            content: domain.shared(),
            registry,
            selected,
            domain,
            account_id,
            plans,
            device: Some(device).into(),
            keys: KeyState {
                online: true,
                link_reported: false,
                ..KeyState::default()
            }
            .into(),
            random: RefCell::new(random),
            outbox: Default::default(),
            queued_missing: Default::default(),
            #[cfg(any(test, feature = "testing"))]
            taken: Default::default(),
            published: Default::default(),
            creations: Default::default(),
            uploads: RefCell::new(Uploads {
                loopless: cfg!(any(test, feature = "testing")),
                #[cfg(any(test, feature = "testing"))]
                older: false,
                ..Default::default()
            }),
            account_check: Default::default(),
            account_dropped: Default::default(),
            missing: Default::default(),
            settling: Default::default(),
            waiting_reads: Default::default(),
            outwaited: Default::default(),
            authority_reads: Default::default(),
            settle_backoff: Default::default(),
            offline_waiters: Default::default(),
            next_offline_waiter: Default::default(),
            member_changes: Default::default(),
            member_removals: Default::default(),
            added_members: Default::default(),
            #[cfg(any(test, feature = "testing"))]
            system_tables: Default::default(),
            held_clock: Default::default(),
            #[cfg(any(test, feature = "testing"))]
            passed: Default::default(),
            drive_clock: Default::default(),
            classical_keys: Default::default(),
            earlier_classical_keys: Default::default(),
            classical_keys_version: Default::default(),
            merges: Default::default(),
            repairable: Default::default(),
            next_write: Default::default(),
            member_watch: Default::default(),
            written: Default::default(),
        }
    }

    /// The most entries the member-change queue keeps: [`MAX_REPORTS`], or
    /// fewer in a test. The queue of member removals has no bound.
    pub(crate) fn member_queue_bound(&self) -> usize {
        #[cfg(any(test, feature = "testing"))]
        if let Some(bound) = self.member_watch.borrow().member_queue_bound {
            return bound;
        }
        MAX_REPORTS
    }

    pub(crate) fn recent_writes(&self) -> BTreeSet<SpaceAddress> {
        let now = self.now();
        let mut recent = self.written.borrow_mut();
        recent.retain(|_, last| now.duration_since(*last) < std::time::Duration::from_secs(60));
        recent.keys().cloned().collect()
    }

    pub(crate) fn note_write(&self, address: &SpaceAddress) {
        let now = self.now();
        let last = self.written.borrow_mut().insert(address.clone(), now);
        let watch = self.member_watch.borrow();
        let subscribed = watch.covered.contains(address) && watch.subscribed.contains(address);
        drop(watch);
        if !subscribed
            && last
                .is_none_or(|time| now.duration_since(time) >= std::time::Duration::from_secs(60))
        {
            self.member_watch
                .borrow_mut()
                .spaces
                .entry(address.clone())
                .or_default()
                .version = None;
            let mut keys = self.keys.borrow_mut();
            keys.rotation_evaluated.remove(address);
            keys.space_removals.insert(address.clone(), true);
        }
    }

    pub(crate) fn notice_member_changes(&self) {
        let mut watch = self.member_watch.borrow_mut();
        let mut changed = BTreeSet::new();
        watch.streams.retain(|&table, sub| {
            let (mut accounts, closed) = sub.rows.changes(crate::account::rows::row_account_id);
            if closed {
                accounts.extend(sub.accounts.iter().cloned());
            }
            changed.extend(accounts.into_iter().map(|id| (table, id)));
            !closed
        });
        let mut affected = BTreeSet::new();
        for account in changed {
            if let Some(spaces) = watch.by_account.get(&account) {
                affected.extend(spaces.iter().cloned());
            }
        }
        let mut members_changed = Vec::new();
        let account = std::cell::RefCell::new(BTreeMap::new());
        let mut chain_changed = BTreeSet::new();
        let mut lost_watch = false;
        for (table, sub) in &mut watch.space_streams {
            let (spaces, closed) = sub.changes(|row| {
                if let Some(jazz::records::Value::Uuid(id)) = row.cell("accountId") {
                    account.borrow_mut().insert(row.row_uuid(), id.to_string());
                }
                row_space(row)
            });
            lost_watch |= closed;
            if matches!(
                *table,
                crate::account::rows::SPACE_ROOTS | crate::account::rows::SPACE_SUCCESSORS
            ) {
                chain_changed.extend(spaces.iter().cloned());
            }
            if *table == crate::account::rows::SPACE_MEMBERS {
                // An opened stream also tells of those the authority showed.
                let uploads = self.uploads.borrow();
                for space in &spaces {
                    let seen = uploads.members_seen.get(space);
                    let account = account.borrow();
                    let now = (sub.rows.iter().filter(|(_, (of, _))| of == space))
                        .map(|(row, _)| account.get(row).cloned())
                        .collect::<Option<BTreeSet<_>>>();
                    if now.is_none() || now.as_ref() != seen {
                        members_changed.push(space.clone());
                    }
                }
                drop(uploads);
            }
            affected.extend(spaces);
        }
        for space in chain_changed {
            if let Some(deps) = watch.spaces.get_mut(&space) {
                deps.version = None;
            }
        }
        let mut keys = self.keys.borrow_mut();
        if lost_watch {
            watch.invalidate_coverage(&mut keys);
        }
        for space in affected {
            keys.rotation_evaluated.remove(&space);
            keys.space_removals.insert(space.clone(), true);
            watch.changed.insert(space);
        }
        for space in members_changed {
            self.uploads.borrow_mut().forget_shared(Some(&space));
        }
    }
}

/// Queues `missing`, at most `cap` entries. A full queue drops its oldest
/// entry of a space that is not backed off: a backed-off space's entries
/// are the rows its reads are unresolved for (re-queued ahead of newer
/// ones), so they go last. When every entry is backed off, `missing` itself
/// is dropped. A dropped entry is never dropped silently: it will not be
/// fetched, and a read reports a missing key only once its fetch settles,
/// so the report a row left out for want of a key gets is returned for it
/// (a later read queues it again). That covers an entry the settle loop
/// re-queues, which no read reports again.
#[must_use]
fn enqueue_missing(
    queue: &mut VecDeque<Missing>,
    backoff: &BTreeMap<SpaceAddress, SettleBackoff>,
    missing: Missing,
    cap: usize,
) -> Option<Report> {
    if queue.contains(&missing) {
        return None;
    }
    if queue.len() >= cap {
        match queue
            .iter()
            .position(|entry| !backoff.contains_key(&entry.space))
        {
            Some(oldest) => {
                let evicted = queue.remove(oldest).expect("a queued entry");
                queue.push_back(missing);
                return Some(Report::MissingKey {
                    table: evicted.table,
                    space: db_address(&evicted.space),
                    epoch_id: evicted.epoch_id,
                });
            }
            None => {
                return Some(Report::MissingKey {
                    table: missing.table,
                    space: db_address(&missing.space),
                    epoch_id: missing.epoch_id,
                });
            }
        }
    }
    queue.push_back(missing);
    None
}

impl Shared {
    /// This device, or [`ClientError::Closed`] once the store was wiped.
    pub(crate) fn device(&self) -> Result<Ref<'_, LocalDevice>, ClientError> {
        Ref::filter_map(self.device.borrow(), Option::as_ref).map_err(|_| ClientError::Closed)
    }

    /// Drops the device's secrets and approval nonce (each zeroed on drop)
    /// and every held key: the store was wiped (§6.4).
    pub(crate) fn forget_secrets(&self) {
        // Nothing delivers once the client is closed: whoever waits for a
        // member's key delivery is told so, not left waiting.
        self.added_members
            .borrow_mut()
            .settle_all(MemberDelivery::Pending(CLOSED_BEFORE_DELIVERY.to_owned()));
        let mut keys = self.keys.borrow_mut();
        keys.closed = true;
        keys.held = Default::default();
        self.device.borrow_mut().take();
        // Derived plaintexts are private local state too.
        self.merges.borrow_mut().clear();
    }

    pub(crate) fn report(&self, report: Report) {
        #[cfg(any(test, feature = "testing"))]
        push_bounded(&mut self.taken.borrow_mut(), report.clone(), MAX_REPORTS);
        let mut queued = self.queued_missing.borrow_mut();
        if let Report::MissingKey {
            table,
            space,
            epoch_id,
        } = &report
            && !queued.insert((table.clone(), unchecked_address(space), epoch_id.clone()))
        {
            return;
        }
        let mut outbox = self.outbox.borrow_mut();
        if let Some(Report::MissingKey {
            table,
            space,
            epoch_id,
        }) = push_bounded(&mut outbox, report, MAX_REPORTS)
        {
            queued.remove(&(table, unchecked_address(&space), epoch_id));
        }
    }

    pub(crate) fn now(&self) -> web_time::Instant {
        if let Some(held) = self.held_clock.get() {
            return held;
        }
        let now = (self.drive_clock.get()).unwrap_or_else(web_time::Instant::now);
        #[cfg(any(test, feature = "testing"))]
        let now = now + self.passed.get();
        now
    }

    /// The random part of a live read's resolution delay: 0–2 s, in
    /// milliseconds (protocol §5.7), so readers do not stampede.
    pub(crate) fn resolution_jitter(&self) -> std::time::Duration {
        let mut bytes = [0u8; 2];
        if self.random.borrow_mut().fill(&mut bytes).is_err() {
            return crate::resolve::RESOLUTION_JITTER;
        }
        let span = crate::resolve::RESOLUTION_JITTER.as_millis() as u64 + 1;
        std::time::Duration::from_millis(u64::from(u16::from_be_bytes(bytes)) % span)
    }

    pub(crate) fn missing(&self, missing: Missing) {
        let dropped = enqueue_missing(
            &mut self.missing.borrow_mut(),
            &self.settle_backoff.borrow(),
            missing,
            MAX_REPORTS,
        );
        if let Some(report) = dropped {
            self.report(report);
        }
    }

    /// Delivers what the hooks reported since the last call to the
    /// listeners, each distinct report once, and `extra` too.
    pub(crate) fn flush(&self, extra: Vec<Report>) {
        let mut outbox = std::mem::take(&mut *self.outbox.borrow_mut());
        self.queued_missing.borrow_mut().clear();
        outbox.extend(extra);
        let mut deliver = Vec::new();
        let listeners = {
            let mut published = self.published.borrow_mut();
            for report in outbox {
                match report {
                    Report::Unreadable(unreadable) => {
                        if published.insert(unreadable.clone()) {
                            deliver.push(Report::Unreadable(unreadable));
                        }
                    }
                    // A read reports the same missing version once per row;
                    // the listeners hear it once.
                    Report::MissingKey {
                        table,
                        space,
                        epoch_id,
                    } => {
                        let key = format!(
                            "missing-key:{table}:{}:{}:{epoch_id}",
                            space.scope_id, space.identifier
                        );
                        if published.insert_event(key) {
                            deliver.push(Report::MissingKey {
                                table,
                                space,
                                epoch_id,
                            });
                        }
                    }
                    other => deliver.push(other),
                }
            }
            published.listeners()
        };
        for report in &deliver {
            for listener in &listeners {
                listener(report);
            }
        }
    }

    /// Forgets which missing versions of `space` the listeners were told:
    /// its keys changed, so one still missing is told again.
    pub(crate) fn forget_missing_keys(&self, space: &SpaceAddress) {
        self.published.borrow_mut().forget_missing_keys(space);
    }

    /// Forgets what was reported for a device and account that are gone
    /// (re-enrolment): reports not yet delivered or polled, the reports and
    /// events already delivered, and with them the spaces watched for
    /// them. The listeners stay; the withdrawals of the reports they hold
    /// reach them with the next delivery.
    pub(crate) fn reset_reports(&self) {
        let withdrawn = self.published.borrow_mut().reset();
        *self.outbox.borrow_mut() = withdrawn.into();
        self.queued_missing.borrow_mut().clear();
    }

    /// Withdraws the reports of `space` with one of `codes`.
    pub(crate) fn withdraw(
        &self,
        space: &SpaceAddress,
        codes: &[UnreadableCode],
        incomplete: Option<UnreadableCode>,
    ) {
        let withdrawn = self
            .published
            .borrow_mut()
            .withdraw(space, codes, incomplete);
        self.flush(withdrawn);
    }

    /// Delivers `report` once per identity among the last 10,000 distinct events.
    pub(crate) fn event(&self, key: String, report: Report) {
        if self.published.borrow_mut().insert_event(key) {
            self.flush(vec![report]);
        }
    }

    /// Tells the app that commits wait for a key of `space` that others hold
    /// or must make, once until they go on: with the next reports.
    pub(crate) fn tell_writes_wait(&self, space: &SpaceAddress) {
        let event = writes_wait_event(space);
        if self.published.borrow_mut().insert_event(event) {
            self.report(Report::WritesWaitForSpaceKey {
                space: db_address(space),
            });
        }
    }

    /// Tells the app that only this device can read a row, once per `repair`.
    pub(crate) fn row_unreadable_to_others(
        &self,
        space: &SpaceAddress,
        table: &str,
        id: RowUuid,
        columns: BTreeSet<String>,
        repair: RepairState,
    ) {
        let key = unreadable_to_others_key(table, id, repair);
        self.event(
            key,
            Report::RowUnreadableToOthers {
                table: table.to_owned(),
                id,
                columns: columns.into_iter().collect(),
                space: db_address(space),
                repair,
            },
        );
    }

    /// Tells the app that `rows` are repaired, also those it was not told of
    /// before: it may keep what an earlier run told it.
    pub(crate) fn rows_repaired(
        &self,
        space: &SpaceAddress,
        table: &str,
        rows: Vec<(RowUuid, BTreeSet<String>)>,
    ) {
        {
            let mut published = self.published.borrow_mut();
            let mut forgotten = BTreeSet::new();
            for (id, _) in &rows {
                for repair in [RepairState::WaitingForKey, RepairState::Refused] {
                    let key = unreadable_to_others_key(table, *id, repair);
                    if published.events.remove(&key) {
                        forgotten.insert(key);
                    }
                }
            }
            if !forgotten.is_empty() {
                published.event_order.retain(|key| !forgotten.contains(key));
            }
        }
        let report = |(id, columns): (RowUuid, BTreeSet<String>)| Report::RowUnreadableToOthers {
            table: table.to_owned(),
            id,
            columns: columns.into_iter().collect(),
            space: db_address(space),
            repair: RepairState::Repaired,
        };
        let told: Vec<_> = rows.into_iter().map(report).collect();
        if !told.is_empty() {
            self.flush(told);
        }
    }

    pub(crate) fn conflicting_account_key(
        &self,
        key: &jazz_e2ee::protocol::account::NonDerivedSealingKey,
    ) {
        self.event(
            format!("conflicting-account-key:{}", key.record_id),
            Report::ConflictingAccountKey {
                record_id: key.record_id.clone(),
                signer_id: key.signer_id.clone(),
                epoch_id: key.epoch_id.clone(),
            },
        );
    }

    pub(crate) fn held_reports(&self) -> Vec<Report> {
        self.published.borrow().held()
    }

    pub(crate) fn listen(&self, listener: Listener) {
        let held = {
            let mut published = self.published.borrow_mut();
            published.listeners.push(listener.clone());
            published.held()
        };
        for report in &held {
            listener(report);
        }
    }
}

/// What makes a report of a row only this device can read the same event.
fn unreadable_to_others_key(table: &str, id: RowUuid, repair: RepairState) -> String {
    format!(
        "row-unreadable-to-others:{}:{table}:{}",
        repair.as_str(),
        id.0
    )
}

/// The core's form of a space address.
pub(crate) fn db_address(address: &SpaceAddress) -> DbSpaceAddress {
    DbSpaceAddress {
        scope_id: address.scope_id.clone(),
        identifier: address.identifier.clone(),
    }
}

/// Copies a coordinate without validating it. The watch reports invalid
/// input during sync, and report identities retain whatever was reported.
pub(crate) fn unchecked_address(address: &DbSpaceAddress) -> SpaceAddress {
    SpaceAddress {
        scope_id: address.scope_id.clone(),
        identifier: address.identifier.clone(),
    }
}

#[cfg(test)]
mod watch_tests {
    use super::*;
    use jazz::db::{Db, DbConfig, DbIdentity, block_on};
    use jazz::ids::{AuthorSubject, NodeUuid};
    use jazz::query::Query;
    use jazz::records::Value;
    use jazz::schema::JazzSchema;
    use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

    /// Alice replaces her watch after Bob updates a row. The opening
    /// snapshot contains the same row ID and owner at a new position.
    /// Only the watch's routing state exposes whether it noticed the change.
    #[test]
    fn a_reopened_watch_notices_a_rows_new_position() {
        block_on(async {
            let schema = JazzSchema::new(
                &SchemaBuilder::new()
                    .table(TableSchemaBuilder::new("notes").column("body", ColumnType::Text))
                    .build(),
            )
            .unwrap();
            let db = Db::open(DbConfig::new(
                schema,
                DbIdentity {
                    node: NodeUuid::from_bytes([1; 16]),
                    author: AuthorSubject::SYSTEM,
                },
            ))
            .await
            .unwrap();
            db.set_authority().await.unwrap();
            let cells =
                |text: &str| BTreeMap::from([("body".to_owned(), Value::String(text.into()))]);
            let inserted = db
                .insert("notes", cells("old"), Default::default())
                .await
                .unwrap();
            let prepared = db.prepare_query(&Query::from("notes")).unwrap();
            let watch = || db.subscribe(&prepared, Default::default());
            let owner = |_: &jazz::db::CurrentRow| Some("bob");
            let mut before = WatchedRows::new(watch().await.unwrap());
            assert_eq!(before.changes(owner), (BTreeSet::from(["bob"]), false));
            db.upsert(
                "notes",
                inserted.row_uuid(),
                cells("new"),
                Default::default(),
            )
            .await
            .unwrap();

            let mut reopened = WatchedRows::new(watch().await.unwrap());
            reopened.rows = before.rows;
            assert_eq!(reopened.changes(owner), (BTreeSet::from(["bob"]), false));
        });
    }
}

/// The runtime clock during one drive of the runtime by its host: read
/// once when the drive starts and answered for all of it, so a turn's many
/// checks of the time cost one clock read. A drive runs without waiting, so
/// the instant is behind by at most the drive's own run: what the drive
/// schedules, it schedules as if it ran at its start. That start is also no
/// earlier than the instant from which the host keeps the deadlines the
/// drive publishes (`JsStore::check_clock`), so none it publishes is
/// dropped as past.
#[derive(Debug, Default)]
pub(crate) struct DriveClock(std::cell::Cell<Option<web_time::Instant>>);

impl DriveClock {
    /// The drive's instant, `None` outside a drive.
    pub(crate) fn get(&self) -> Option<web_time::Instant> {
        self.0.get()
    }

    /// Runs `drive` on one reading of the clock. A drive inside another
    /// keeps the outer one's instant; the instant ends with the outermost
    /// drive, also when it unwinds.
    pub(crate) fn during<R>(&self, drive: impl FnOnce() -> R) -> R {
        if self.0.get().is_some() {
            return drive();
        }
        struct End<'a>(&'a std::cell::Cell<Option<web_time::Instant>>);
        impl Drop for End<'_> {
            fn drop(&mut self) {
                self.0.set(None);
            }
        }
        self.0.set(Some(web_time::Instant::now()));
        let _end = End(&self.0);
        drive()
    }
}

#[cfg(test)]
mod drive_clock_tests {
    use super::DriveClock;

    /// Every check of the time in one drive answers the instant the drive
    /// started at; a nested drive keeps it, and the instant ends with the
    /// outermost drive, so the next drive reads the clock again.
    #[test]
    fn one_drive_reads_the_clock_once() {
        let clock = DriveClock::default();
        assert_eq!(clock.get(), None);
        let before = web_time::Instant::now();
        let (first, second, nested) = clock.during(|| {
            let first = clock.get().expect("inside a drive");
            std::thread::sleep(std::time::Duration::from_millis(2));
            let second = clock.get();
            let nested = clock.during(|| clock.get());
            (first, second, nested)
        });
        assert!(first >= before);
        assert_eq!(second, Some(first));
        assert_eq!(nested, Some(first));
        assert_eq!(clock.get(), None);
        std::thread::sleep(std::time::Duration::from_millis(2));
        let next = clock.during(|| clock.get()).expect("inside a drive");
        assert!(next > first, "a new drive reads the clock again");
    }

    /// A drive that unwinds leaves no instant behind.
    #[test]
    fn an_unwinding_drive_ends_its_instant() {
        let clock = DriveClock::default();
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            clock.during(|| panic!("the drive failed"))
        }));
        assert!(unwound.is_err());
        assert_eq!(clock.get(), None);
    }
}

#[cfg(test)]
mod event_tests {
    use super::*;

    /// Alice sees a repeated row or space report only after eviction. Exercise
    /// the LRU directly to test the 10,000-entry boundary without 10,000 reads.
    #[test]
    fn unreadable_reports_evict_the_least_recently_observed_row_or_space() {
        let mut published = Published::default();
        let row = |i| Unreadable {
            table: "notes".into(),
            id: Some(RowUuid(uuid::Uuid::from_u128(i))),
            column: Some("body".into()),
            code: UnreadableCode::InvalidCiphertext,
            space: None,
        };
        let space = Unreadable {
            id: None,
            column: None,
            space: Some(DbSpaceAddress {
                scope_id: "projects".into(),
                identifier: "plans".into(),
            }),
            code: UnreadableCode::KeyPending,
            ..row(0)
        };
        assert!(published.insert(space.clone()));
        for i in 1..MAX_REPORTS {
            assert!(published.insert(row(i as u128)));
        }
        assert!(!published.insert(space.clone()));
        assert!(!published.insert(row(1)));
        assert!(published.insert(row(MAX_REPORTS as u128)));
        assert!(!published.insert(space));
        assert!(!published.insert(row(1)));
        assert!(published.insert(row(2)));
    }

    /// Alice sees each event once while its identity is retained. Exercise
    /// the cache directly to reach capacity without creating 10,001 accounts.
    #[test]
    fn only_the_oldest_event_identity_is_evicted() {
        let mut published = Published::default();
        for i in 0..MAX_REPORTS {
            assert!(published.insert_event(i.to_string()));
        }
        assert!(!published.insert_event("0".into()));
        assert!(published.insert_event(MAX_REPORTS.to_string()));
        assert!(!published.insert_event("1".into()));
        assert!(published.insert_event("0".into()));
        published.reset();
        assert!(
            published.insert_event(MAX_REPORTS.to_string()),
            "fresh history after re-enrolment"
        );
    }
}

#[cfg(test)]
mod missing_queue_tests {
    use super::*;

    fn entry(space: &str, n: u8) -> Missing {
        Missing {
            table: "notes".to_owned(),
            id: RowUuid::from_bytes([n; 16]),
            column: "body".to_owned(),
            space: SpaceAddress {
                scope_id: "scope".to_owned(),
                identifier: space.to_owned(),
            },
            epoch_id: "e".to_owned(),
            accepted: true,
        }
    }

    fn backed_off(space: &str) -> (SpaceAddress, SettleBackoff) {
        (
            entry(space, 0).space,
            SettleBackoff::after_failure(None, web_time::Instant::now()),
        )
    }

    /// A full queue evicts the oldest entry of a space that is not backed
    /// off, never a backed-off space's re-queued rows.
    #[test]
    fn a_full_queue_keeps_a_backed_off_spaces_rows() {
        let backoff = BTreeMap::from([backed_off("held")]);
        let mut queue = VecDeque::new();
        for (space, n) in [("held", 1), ("other", 2), ("other", 3), ("other", 4)] {
            // The fourth evicts the second, which is reported (see
            // `an_evicted_entry_is_reported`).
            let _ = enqueue_missing(&mut queue, &backoff, entry(space, n), 3);
        }
        let ids: Vec<u8> = queue.iter().map(|e| e.id.as_bytes()[0]).collect();
        assert_eq!(ids, [1, 3, 4]);
    }

    /// An entry a full queue evicts is never dropped silently: it will not
    /// be fetched, and its read reports a missing key only once a fetch
    /// settles, so the report it would get is returned for it. A unit test:
    /// filling the queue through reads takes 10,000 rows.
    #[test]
    fn an_evicted_entry_is_reported() {
        let backoff = BTreeMap::new();
        let mut queue = VecDeque::new();
        for n in 1..=3 {
            assert_eq!(
                enqueue_missing(&mut queue, &backoff, entry("first", n), 3),
                None
            );
        }
        let evicted = entry("first", 1);
        assert_eq!(
            enqueue_missing(&mut queue, &backoff, entry("second", 4), 3),
            Some(Report::MissingKey {
                table: evicted.table.clone(),
                space: db_address(&evicted.space),
                epoch_id: evicted.epoch_id,
            })
        );
    }

    /// When every queued entry is backed off, the newcomer is dropped.
    #[test]
    fn a_queue_of_only_backed_off_rows_keeps_its_entries_when_full() {
        let backoff = BTreeMap::from([backed_off("held")]);
        let mut queue = VecDeque::new();
        for n in 1..=3 {
            assert_eq!(
                enqueue_missing(&mut queue, &backoff, entry("held", n), 3),
                None
            );
        }
        let _ = enqueue_missing(&mut queue, &backoff, entry("other", 4), 3);
        let ids: Vec<u8> = queue.iter().map(|e| e.id.as_bytes()[0]).collect();
        assert_eq!(ids, [1, 2, 3]);
    }

    /// A newcomer a full queue of backed-off rows drops is not dropped
    /// silently: it gets the report of a row left out for want of a key.
    #[test]
    fn a_dropped_newcomer_is_reported() {
        let backoff = BTreeMap::from([backed_off("held")]);
        let mut queue = VecDeque::new();
        for n in 1..=3 {
            assert_eq!(
                enqueue_missing(&mut queue, &backoff, entry("held", n), 3),
                None
            );
        }
        let dropped = entry("other", 4);
        assert_eq!(
            enqueue_missing(&mut queue, &backoff, dropped.clone(), 3),
            Some(Report::MissingKey {
                table: dropped.table.clone(),
                space: db_address(&dropped.space),
                epoch_id: dropped.epoch_id,
            })
        );
    }
}

/// Why a member's key delivery is left to later when the client closes
/// before it settled.
pub(crate) const CLOSED_BEFORE_DELIVERY: &str =
    "closed: the client closed before the key delivery to the member settled";

/// How the key delivery to an account a member row of this client's writes
/// added settled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemberDelivery {
    /// The authority accepted a delivery of every version this device
    /// holds that the account lacked, or it already had them.
    Delivered,
    /// The space has no root, so no key: there is nothing to deliver yet.
    /// The write that creates its root does not wait for deliveries.
    NothingToDeliverYet,
    /// Not delivered now, with why, `"<code>: <message>"`: the runtime's
    /// passes, or another holder's, deliver later where they can (no
    /// sealing key yet, offline, a failed pass), or nothing can (an
    /// account history this client cannot read).
    Pending(String),
}

/// A member row this client's writes added: the account it added, in its
/// space.
#[derive(Debug, Clone)]
pub(crate) struct AddedMember {
    pub space: SpaceAddress,
    pub account: String,
}

/// A write that staged a space's root: the space, and the root's row ID
/// in the space roots table.
#[derive(Debug, Clone)]
pub(crate) struct RootWrite {
    pub space: SpaceAddress,
    pub root_id: String,
    /// The root went up alone, ahead of the write.
    pub alone: bool,
    /// The write's transaction, by its portable ID, once committed.
    pub tx: Option<String>,
}

/// Where an [`AddedMember`] row is.
#[derive(Debug, Clone)]
enum RowState {
    /// Staged by a write, nobody waits for it: the space's usual pass
    /// serves it.
    Queued,
    /// The app waits for it: it gets a targeted pass of its own.
    Waited,
    /// Its last wait settled with this outcome, or (`None`) it was left to
    /// the space's usual passes: its pass ran, or the waits for it ended
    /// first. A wait for it again waits for a new targeted pass, unless it
    /// was delivered.
    Settled(Option<MemberDelivery>),
}

#[derive(Debug)]
struct AddedRow {
    member: AddedMember,
    state: RowState,
    /// How many times its waits settled: a wait is answered by the next
    /// one after it began.
    settles: u64,
    /// The waits for it now.
    waiters: usize,
    /// The outcome its waits last settled with.
    last: Option<MemberDelivery>,
    /// Its place in `queued_order`, while queued.
    queued_at: Option<u64>,
    /// Its place in `settled_order`, while settled and kept there.
    settled_at: Option<u64>,
    /// Pushed out of `settled_order` while waited for: dropped when the
    /// last wait for it ends.
    evict: bool,
}

/// The rows of a space the app waits for.
#[derive(Debug, Default)]
struct WaitedSpace {
    rows: BTreeSet<RowUuid>,
    /// Its targeted pass is due at the next sync: rows were waited for
    /// since the last one, or that one settled none (it ran too early, or
    /// failed) and its retry came due.
    due: bool,
}

/// The member rows this client's writes added (protocol §3.4). A row is
/// queued until the space's pass ran; the app's wait for it makes it
/// waited until its targeted pass settles it. Every waiter reads the
/// outcome, which is kept for the last [`MAX_REPORTS`] settled rows. A row
/// waited for is dropped only once its last wait ends.
#[derive(Debug, Default)]
pub(crate) struct AddedMembers {
    rows: BTreeMap<RowUuid, AddedRow>,
    /// The rows of writes that staged a space's root, each with the root
    /// and the sequence number it was marked at: a wait for the write
    /// that stored the root waits for the space's members.
    roots: BTreeMap<RowUuid, (RootWrite, u64)>,
    /// The marked rows, oldest first, by sequence number.
    roots_order: BTreeMap<u64, RowUuid>,
    queued: BTreeMap<SpaceAddress, BTreeSet<RowUuid>>,
    /// The queued rows, oldest first, by the sequence number they were
    /// queued at.
    queued_order: BTreeMap<u64, RowUuid>,
    waited: BTreeMap<SpaceAddress, WaitedSpace>,
    /// The settled rows kept, oldest first, by the sequence number they
    /// settled at.
    settled_order: BTreeMap<u64, RowUuid>,
    next_seq: u64,
    wakers: Vec<std::task::Waker>,
    /// Order entries visited to take rows out of `queued_order` and
    /// `settled_order`, for tests bounding the cost of removal.
    #[cfg(test)]
    removal_visits: usize,
}

impl AddedMembers {
    /// A member row a write staged. Past `bound` queued rows the oldest is
    /// left to the space's passes, as one whose pass ran is.
    pub(crate) fn add(&mut self, row: RowUuid, member: AddedMember, bound: usize) {
        if let Some(kept) = self.rows.get(&row)
            && matches!(kept.state, RowState::Waited)
        {
            return;
        }
        self.unindex(row);
        self.unorder_settled(row);
        let (settles, waiters, last) = self.rows.get(&row).map_or((0, 0, None), |kept| {
            (kept.settles, kept.waiters, kept.last.clone())
        });
        self.queued
            .entry(member.space.clone())
            .or_default()
            .insert(row);
        let seq = self.next_seq();
        self.queued_order.insert(seq, row);
        self.rows.insert(
            row,
            AddedRow {
                member,
                state: RowState::Queued,
                settles,
                waiters,
                last,
                queued_at: Some(seq),
                settled_at: None,
                evict: false,
            },
        );
        while self.queued_order.len() > bound {
            let Some((_, oldest)) = self.queued_order.first_key_value() else {
                break;
            };
            self.leave_to_passes(*oldest);
        }
    }

    /// Counts `visited` order entries toward the removal visits tests read.
    #[cfg_attr(not(test), allow(unused_variables))]
    fn visited(&mut self, visited: usize) {
        #[cfg(test)]
        {
            self.removal_visits += visited;
        }
    }

    fn next_seq(&mut self) -> u64 {
        self.next_seq += 1;
        self.next_seq
    }

    /// Keeps `row`, settled now, as the newest settled row.
    fn order_settled(&mut self, row: RowUuid) {
        let seq = self.next_seq();
        if let Some(kept) = self.rows.get_mut(&row) {
            kept.settled_at = Some(seq);
            kept.evict = false;
            self.settled_order.insert(seq, row);
        }
    }

    /// Takes `row` out of the settled order: it is queued or waited for
    /// again.
    fn unorder_settled(&mut self, row: RowUuid) {
        let Some(kept) = self.rows.get_mut(&row) else {
            return;
        };
        kept.evict = false;
        if let Some(seq) = kept.settled_at.take() {
            self.settled_order.remove(&seq);
            self.visited(1);
        }
    }

    /// A write of `row` staged the root `root`. The last
    /// [`MAX_REPORTS`] marks are kept.
    pub(crate) fn root_written(&mut self, row: RowUuid, root: RootWrite) {
        self.root_forgotten(row);
        let seq = self.next_seq();
        self.roots.insert(row, (root, seq));
        self.roots_order.insert(seq, row);
        while self.roots_order.len() > MAX_REPORTS {
            if let Some((_, oldest)) = self.roots_order.pop_first() {
                self.roots.remove(&oldest);
            }
        }
    }

    /// The root a write of `row` staged, if one did.
    /// This client's transaction `tx` wrote `row`: the first since its mark
    /// is the marked write.
    pub(crate) fn root_write_committed(&mut self, row: RowUuid, tx: impl FnOnce() -> String) {
        if let Some((root, _)) = self.roots.get_mut(&row)
            && root.alone
            && root.tx.is_none()
        {
            root.tx = Some(tx());
        }
    }

    pub(crate) fn root_of(&self, row: RowUuid) -> Option<RootWrite> {
        self.roots.get(&row).map(|(root, _)| root.clone())
    }

    /// Forgets the mark of `row`.
    pub(crate) fn root_forgotten(&mut self, row: RowUuid) {
        if let Some((_, seq)) = self.roots.remove(&row) {
            self.roots_order.remove(&seq);
        }
    }

    /// Forgets the marks of the roots `root_ids`, which the database
    /// dropped: their writes stored no root.
    pub(crate) fn roots_dropped(&mut self, root_ids: &BTreeSet<String>) {
        let rows: Vec<RowUuid> = self
            .roots
            .iter()
            .filter(|(_, (root, _))| root_ids.contains(&root.root_id))
            .map(|(row, _)| *row)
            .collect();
        for row in rows {
            self.root_forgotten(row);
        }
    }

    /// A member row of `space` found in the store, unless this client has
    /// it already: queued, as one its own write added.
    pub(crate) fn add_found(&mut self, row: RowUuid, member: AddedMember, bound: usize) {
        if !self.rows.contains_key(&row) {
            self.add(row, member, bound);
        }
    }

    /// Takes `row` out of the queued and waited indexes.
    fn unindex(&mut self, row: RowUuid) {
        let Some(kept) = self.rows.get_mut(&row) else {
            return;
        };
        if let Some(seq) = kept.queued_at.take() {
            self.queued_order.remove(&seq);
            self.visited(1);
        }
        let Some(kept) = self.rows.get(&row) else {
            return;
        };
        let space = &kept.member.space;
        match kept.state {
            RowState::Queued => {
                if let Some(rows) = self.queued.get_mut(space) {
                    rows.remove(&row);
                    if rows.is_empty() {
                        self.queued.remove(space);
                    }
                }
            }
            RowState::Waited => {
                if let Some(waited) = self.waited.get_mut(space) {
                    waited.rows.remove(&row);
                    if waited.rows.is_empty() {
                        self.waited.remove(space);
                    }
                }
            }
            RowState::Settled(_) => {}
        }
    }

    /// Leaves `row` to the space's usual passes, unanswered: a later wait
    /// for it waits for a targeted pass.
    fn leave_to_passes(&mut self, row: RowUuid) {
        self.unindex(row);
        if let Some(kept) = self.rows.get_mut(&row) {
            kept.state = RowState::Settled(None);
            self.order_settled(row);
        }
        self.trim();
    }

    /// The rows of `space` queued now, for [`AddedMembers::pass_ran`].
    pub(crate) fn queued_rows(&self, space: &SpaceAddress) -> BTreeSet<RowUuid> {
        self.queued.get(space).cloned().unwrap_or_default()
    }

    /// The space's pass ran and served the rows `rows` that were queued
    /// before it read: they leave the queue.
    pub(crate) fn pass_ran(&mut self, rows: &BTreeSet<RowUuid>) {
        for row in rows {
            if self
                .rows
                .get(row)
                .is_some_and(|kept| matches!(kept.state, RowState::Queued))
            {
                self.leave_to_passes(*row);
            }
        }
    }

    /// The rows of `space` the app waits for, with their accounts.
    pub(crate) fn targets(&self, space: &SpaceAddress) -> BTreeMap<RowUuid, String> {
        self.waited
            .get(space)
            .map(|waited| {
                waited
                    .rows
                    .iter()
                    .filter_map(|row| Some((*row, self.rows.get(row)?.member.account.clone())))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The spaces whose targeted pass is due.
    pub(crate) fn due_spaces(&self) -> BTreeSet<SpaceAddress> {
        self.waited
            .iter()
            .filter(|(_, waited)| waited.due)
            .map(|(space, _)| space.clone())
            .collect()
    }

    /// Order entries visited to take rows out of the queued and settled
    /// orders so far.
    #[cfg(test)]
    pub(crate) fn removal_visits(&self) -> usize {
        self.removal_visits
    }

    /// How many rows the app waits for.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn waited_count(&self) -> usize {
        self.waited.values().map(|waited| waited.rows.len()).sum()
    }

    /// Whether the app waits for rows of `space`.
    pub(crate) fn has_targets(&self, space: &SpaceAddress) -> bool {
        self.waited.contains_key(space)
    }

    /// Whether the app waits for rows of `space` other than `rows`.
    pub(crate) fn has_targets_beyond(
        &self,
        space: &SpaceAddress,
        rows: &BTreeMap<RowUuid, String>,
    ) -> bool {
        self.waited
            .get(space)
            .is_some_and(|waited| waited.rows.iter().any(|row| !rows.contains_key(row)))
    }

    /// The targeted pass over `space` ran: the next waits for its retry,
    /// or for rows waited for anew.
    pub(crate) fn tried(&mut self, space: &SpaceAddress) {
        if let Some(waited) = self.waited.get_mut(space) {
            waited.due = false;
        }
    }

    /// The app waits for `rows`: each not delivered yet is waited for, its
    /// targeted pass due. The spaces they are in.
    pub(crate) fn await_rows(&mut self, rows: &[RowUuid]) -> BTreeSet<SpaceAddress> {
        let mut spaces = BTreeSet::new();
        for row in rows {
            let Some(kept) = self.rows.get(row) else {
                continue;
            };
            if matches!(
                kept.state,
                RowState::Settled(Some(MemberDelivery::Delivered))
            ) {
                continue;
            }
            let space = kept.member.space.clone();
            if !matches!(kept.state, RowState::Waited) {
                self.unindex(*row);
                self.unorder_settled(*row);
                self.rows.get_mut(row).expect("found above").state = RowState::Waited;
            }
            let waited = self.waited.entry(space.clone()).or_default();
            waited.rows.insert(*row);
            waited.due = true;
            spaces.insert(space);
        }
        spaces
    }

    /// Settles `row` with `outcome`, unless it settled already.
    fn settle(&mut self, row: RowUuid, outcome: MemberDelivery) {
        let Some(kept) = self.rows.get(&row) else {
            return;
        };
        if matches!(kept.state, RowState::Settled(_)) {
            return;
        }
        self.unindex(row);
        let kept = self.rows.get_mut(&row).expect("found above");
        kept.state = RowState::Settled(Some(outcome.clone()));
        kept.last = Some(outcome);
        kept.settles += 1;
        self.order_settled(row);
        self.trim();
        for waker in self.wakers.drain(..) {
            waker.wake();
        }
    }

    /// Settles the waited rows among `rows`, each with `outcome(account)`:
    /// rows waited for after a pass began wait for one of their own.
    pub(crate) fn settle_rows(
        &mut self,
        rows: &BTreeMap<RowUuid, String>,
        outcome: impl Fn(&str) -> MemberDelivery,
    ) {
        for (row, account) in rows {
            if self
                .rows
                .get(row)
                .is_some_and(|kept| matches!(kept.state, RowState::Waited))
            {
                self.settle(*row, outcome(account));
            }
        }
    }

    /// Settles every waited row of `space` with `outcome`.
    pub(crate) fn settle_space(&mut self, space: &SpaceAddress, outcome: MemberDelivery) {
        let rows = self.targets(space);
        self.settle_rows(&rows, |_| outcome.clone());
    }

    /// Settles `rows` waited for or queued with `outcome` (the client is
    /// offline: no pass can run now).
    pub(crate) fn settle_now(&mut self, rows: &[RowUuid], outcome: MemberDelivery) {
        for row in rows {
            let settle = self.rows.get(row).is_some_and(|kept| match &kept.state {
                RowState::Queued | RowState::Waited | RowState::Settled(None) => true,
                RowState::Settled(Some(done)) => *done != MemberDelivery::Delivered,
            });
            if settle {
                if let Some(kept) = self.rows.get_mut(row)
                    && matches!(kept.state, RowState::Settled(_))
                {
                    // Settled before: waits again, to be settled now.
                    kept.state = RowState::Waited;
                    let space = kept.member.space.clone();
                    self.waited.entry(space).or_default().rows.insert(*row);
                    self.unorder_settled(*row);
                }
                self.settle(*row, outcome.clone());
            }
        }
    }

    /// Settles `row` with `outcome` if it is queued or waited for.
    pub(crate) fn settle_row(&mut self, row: RowUuid, outcome: MemberDelivery) {
        self.settle(row, outcome);
    }

    /// Settles every row queued or waited for.
    pub(crate) fn settle_all(&mut self, outcome: MemberDelivery) {
        let rows: Vec<RowUuid> = self
            .rows
            .iter()
            .filter(|(_, kept)| !matches!(kept.state, RowState::Settled(_)))
            .map(|(row, _)| *row)
            .collect();
        for row in rows {
            self.settle(row, outcome.clone());
        }
    }

    /// Drops the oldest settled rows past [`MAX_REPORTS`]. One still waited
    /// for is dropped when its last wait ends.
    fn trim(&mut self) {
        while self.settled_order.len() > MAX_REPORTS {
            let Some((_, oldest)) = self.settled_order.pop_first() else {
                break;
            };
            let Some(kept) = self.rows.get_mut(&oldest) else {
                continue;
            };
            kept.settled_at = None;
            if kept.waiters == 0 {
                self.rows.remove(&oldest);
            } else {
                kept.evict = true;
            }
        }
    }

    /// A wait for `row` begins: the settle count it waits past, `None`
    /// when it is not waited for (it is answered now).
    pub(crate) fn begin_wait(&mut self, row: RowUuid) -> Option<u64> {
        let kept = self.rows.get_mut(&row)?;
        if !matches!(kept.state, RowState::Waited) {
            return None;
        }
        kept.waiters += 1;
        Some(kept.settles)
    }

    /// A wait for `row` ended, answered or not. The last to end unanswered
    /// leaves the row to the space's passes: nobody waits for it now.
    pub(crate) fn end_wait(&mut self, row: RowUuid) {
        let Some(kept) = self.rows.get_mut(&row) else {
            return;
        };
        kept.waiters = kept.waiters.saturating_sub(1);
        if kept.waiters > 0 {
            return;
        }
        let waited = matches!(kept.state, RowState::Waited);
        let evicted = kept.evict && matches!(kept.state, RowState::Settled(_));
        if waited {
            self.leave_to_passes(row);
        } else if evicted {
            self.rows.remove(&row);
        }
    }

    /// The answer to a wait for `row` that began at `started` (see
    /// [`AddedMembers::begin_wait`]): `None` while it waits, else the
    /// outcome, `Some(None)` for a row this client has none for.
    pub(crate) fn answer(
        &self,
        row: RowUuid,
        started: Option<u64>,
    ) -> Option<Option<MemberDelivery>> {
        let Some(kept) = self.rows.get(&row) else {
            return Some(None);
        };
        match started {
            Some(started) if kept.settles <= started => None,
            Some(_) => Some(kept.last.clone()),
            None => match &kept.state {
                RowState::Settled(outcome) => Some(outcome.clone()),
                RowState::Queued | RowState::Waited => Some(kept.last.clone()),
            },
        }
    }

    pub(crate) fn wait(&mut self, waker: &std::task::Waker) {
        if !self.wakers.iter().any(|kept| kept.will_wake(waker)) {
            self.wakers.push(waker.clone());
        }
    }
}

#[cfg(test)]
mod added_members_tests {
    use super::*;

    fn row(i: usize) -> RowUuid {
        RowUuid(uuid::Uuid::from_u128(i as u128 + 1))
    }

    fn space() -> SpaceAddress {
        SpaceAddress {
            scope_id: "projects".into(),
            identifier: "plans".into(),
        }
    }

    fn member() -> AddedMember {
        AddedMember {
            space: space(),
            account: "bob".into(),
        }
    }

    #[test]
    fn rows_of_a_wait_past_the_limit_are_dropped_when_their_waits_end() {
        let mut added = AddedMembers::default();
        let rows: Vec<RowUuid> = (0..MAX_REPORTS + 500).map(row).collect();
        for row in &rows {
            added.add(*row, member(), usize::MAX);
        }
        added.await_rows(&rows);
        let started: Vec<Option<u64>> = rows.iter().map(|row| added.begin_wait(*row)).collect();
        added.settle_space(&space(), MemberDelivery::Delivered);

        // Every waiter still reads its outcome.
        for (row, started) in rows.iter().zip(&started) {
            assert!(started.is_some());
            assert_eq!(
                added.answer(*row, *started),
                Some(Some(MemberDelivery::Delivered))
            );
        }
        assert_eq!(added.rows.len(), rows.len());

        for row in &rows {
            added.end_wait(*row);
        }
        assert_eq!(added.rows.len(), MAX_REPORTS);
        assert_eq!(added.settled_order.len(), MAX_REPORTS);
        assert!(!added.rows.contains_key(&rows[0]));
        assert!(added.rows.contains_key(&rows[rows.len() - 1]));
    }

    #[test]
    fn a_pass_over_a_full_queue_leaves_every_row_to_the_passes() {
        let mut added = AddedMembers::default();
        let rows: Vec<RowUuid> = (0..MAX_REPORTS).map(row).collect();
        for row in &rows {
            added.add(*row, member(), usize::MAX);
        }
        let queued = added.queued_rows(&space());
        assert_eq!(queued.len(), MAX_REPORTS);
        let before = added.removal_visits();
        added.pass_ran(&queued);
        // Each row leaves the queue at the cost of one entry, not a scan.
        assert!(added.removal_visits() - before <= MAX_REPORTS);

        assert!(added.queued_rows(&space()).is_empty());
        assert!(added.queued_order.is_empty());
        assert_eq!(added.settled_order.len(), MAX_REPORTS);
        for row in &rows {
            assert!(matches!(added.rows[row].state, RowState::Settled(None)));
        }
    }

    #[test]
    fn a_row_queued_again_is_the_newest_in_the_queue() {
        let mut added = AddedMembers::default();
        for i in 0..3 {
            added.add(row(i), member(), 3);
        }
        added.pass_ran(&BTreeSet::from([row(0)]));
        added.add(row(0), member(), 3);
        added.add(row(3), member(), 3);

        // Past the bound, the oldest queued row (1) leaves the queue, not the
        // one queued again.
        assert_eq!(
            added.queued_rows(&space()),
            BTreeSet::from([row(0), row(2), row(3)])
        );
        assert_eq!(added.queued_order.len(), 3);
        assert!(matches!(added.rows[&row(1)].state, RowState::Settled(None)));
        assert_eq!(added.settled_order.len(), 1);
    }
}

#[cfg(test)]
mod collector_tests {
    use super::*;

    /// Contract: a repair read collects what is noted while it runs itself,
    /// across its waits, and nothing another read notes in between, before
    /// or after.
    #[test]
    fn a_repair_read_collects_only_its_own_notes() {
        let collector = Collector::default();
        let space = SpaceAddress {
            scope_id: uuid::Uuid::nil().to_string(),
            identifier: uuid::Uuid::nil().to_string(),
        };
        let row = |n: u128| RowUuid(uuid::Uuid::from_u128(n));
        let note = |n| collector.note("notes", row(n), &space, "body");
        note(1);
        let mut read = std::pin::pin!(collector.during(async {
            note(2);
            let mut waited = false;
            std::future::poll_fn(|_| match std::mem::replace(&mut waited, true) {
                true => std::task::Poll::Ready(()),
                false => std::task::Poll::Pending,
            })
            .await;
            note(3);
        }));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(read.as_mut().poll(&mut context).is_pending());
        note(4);
        let std::task::Poll::Ready(((), noted)) = read.as_mut().poll(&mut context) else {
            panic!("the read waits once");
        };
        note(5);
        let rows: Vec<RowUuid> = noted.into_keys().map(|(_, row)| row).collect();
        assert_eq!(rows, [row(2), row(3)]);
    }
}
