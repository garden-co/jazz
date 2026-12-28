//! The database's encryption hooks over the keys this device holds
//! (`E2EE_PROTOCOL.md` §4, §5; core hooks note H2–H5).
//!
//! They never await and never call the database: what they lack they
//! report. A write to a space with no usable held key is `NeedsKey`; a
//! read leaves out the rows whose version this device does not hold and
//! lists the versions for the runtime. A held key permits the write
//! (§5.1): nothing else is checked here.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use jazz::db::{CurrentRow, Error, ErrorCode, Reason, WireOp, WireWrite};
use jazz::e2ee::{
    AppNames, E2eeDeclarations, E2eeHooks, E2eeRefusal, EpochSetId, MergeCell, OpenOutcome,
    QueryPlan, ReadSite, Residual, ResidualPred, SealError, StreamSealer, StreamTarget, Unreadable,
    UnreadableCode, Upload, WriteCells, WriteKind,
};
use jazz::ids::RowUuid;
use jazz::query::{Operand, Predicate, Query};
use jazz::records::Value;
use jazz::tools::deployment::artifact::encryption::{equality_column, is_equality_token_column};
use jazz_e2ee::Zeroizing;
use jazz_e2ee::agility::StreamWriter;
use jazz_e2ee::primitives::hash::sha256;
use jazz_e2ee::protocol::content::cells::{
    CellInput, KeyLookups, Opened, begin_stream, open_cell_with, seal_cells,
};
use jazz_e2ee::protocol::content::equality::{
    QueryPlan as EqualityPlan, TableTarget, plan_equality,
};
use jazz_e2ee::protocol::content::{
    ContentError, DataError, EncryptedColumn, KeyMark, RowTarget, WriteChoice, WriteKey,
};
use jazz_e2ee::protocol::records::space::SpaceAddress;
use jazz_e2ee::records::{EqualityValue, RecordKind, read_stored_record};

use crate::account::rows::{Row, SPACE_MEMBERS, SPACE_ROOTS, unwrap_optional};
use crate::merges::{Deriver, Effective, Notice};
use crate::state::{
    Catalogue, KeyState, Missing, Report, Shared, TablePlan, WaitsFor, db_address, not_observed,
    push_bounded, unchecked_address, writes_wait_event,
};
use crate::values::ColumnCodec;

/// The hooks a database opens with; a handle on the runtime's state.
pub(crate) struct Hooks {
    pub(crate) declarations: E2eeDeclarations,
    pub(crate) shared: Rc<Shared>,
}

fn rejected(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::WriteRejected, message)
}

fn closed() -> Error {
    Error::new(ErrorCode::Protocol, "the encryption runtime was closed")
}

/// A failure of the crypto provider or the library: loud, never a data
/// error (protocol §0, §7).
fn failed(error: ContentError) -> Error {
    Error::new(ErrorCode::Protocol, format!("encryption failed: {error}"))
}

pub(crate) fn unsupported_query(what: &str, table: &str) -> Error {
    Error::new(
        ErrorCode::Query,
        format!("Reading encrypted table `{table}` with {what} is not supported yet"),
    )
}

/// A space cell's row ID, `None` when it is null or absent.
fn identifier(value: Option<&Value>) -> Result<Option<String>, ()> {
    match value.and_then(unwrap_optional) {
        None => Ok(None),
        Some(Value::Uuid(id)) => Ok(Some(id.to_string())),
        Some(_) => Err(()),
    }
}

/// An omitted space keeps the stored coordinate. A named space, including
/// null, must match the coordinate of an existing row.
pub(super) fn write_space(
    given: Option<&Value>,
    stored: Option<&Value>,
) -> Result<Option<String>, SealError> {
    let parse = |cell| {
        identifier(cell)
            .map_err(|()| SealError::Refused(rejected("an encrypted row's space is not a row ID")))
    };
    let Some(value) = given else {
        return parse(stored);
    };
    let space = parse(Some(value))?;
    if stored.is_some() && space != parse(stored)? {
        return Err(SealError::Refused(rejected(
            "an encrypted row cannot change its space through an ordinary write",
        )));
    }
    Ok(space)
}

pub(crate) fn code(error: DataError) -> UnreadableCode {
    match error {
        DataError::KeyUnavailable => UnreadableCode::KeyUnavailable,
        DataError::KeyPending => UnreadableCode::KeyPending,
        DataError::SpacePending => UnreadableCode::SpacePending,
        DataError::UnsupportedFormat => UnreadableCode::UnsupportedFormat,
        DataError::EmptyCell => UnreadableCode::EmptyCell,
        DataError::StaleSpace => UnreadableCode::StaleSpace,
        DataError::InvalidCiphertext | DataError::EncryptionFailed => {
            UnreadableCode::InvalidCiphertext
        }
    }
}

pub(crate) fn column<'a>(
    catalogue: &'a Catalogue,
    table: &str,
    name: &str,
    codec: &'a ColumnCodec,
) -> Result<EncryptedColumn<'a>, Error> {
    Ok(EncryptedColumn {
        column_id: catalogue.column(table, name)?,
        cell_type: &codec.cell_type,
        equality: codec.equality,
        is_bytes: codec.is_bytes,
    })
}

impl Hooks {
    /// Tell the app what deriving a cell found (protocol §5.7): an input
    /// treated as absent because it did not decrypt, a merge past the
    /// budget, a resolution that differs from the derivation.
    fn merge_notices(
        &self,
        table: &str,
        id: RowUuid,
        column: &str,
        space: &SpaceAddress,
        notices: Vec<Notice>,
    ) {
        for notice in notices {
            let report = match notice {
                Notice::UnreadableInput => Report::Unreadable(Unreadable {
                    table: table.to_owned(),
                    id: Some(id),
                    column: Some(column.to_owned()),
                    code: UnreadableCode::InvalidCiphertext,
                    space: Some(db_address(space)),
                }),
                Notice::Fallback(mark) => {
                    if !self.shared.merges.borrow_mut().first_report(&mark, false) {
                        continue;
                    }
                    Report::MergeFallback {
                        table: table.to_owned(),
                        id,
                        column: column.to_owned(),
                    }
                }
                Notice::Mismatch(mark) => {
                    if !self.shared.merges.borrow_mut().first_report(&mark, true) {
                        continue;
                    }
                    Report::MergeMismatch {
                        table: table.to_owned(),
                        id,
                        column: column.to_owned(),
                    }
                }
                // Noted once per mark by the deriver.
                Notice::ResolutionUnreadable => Report::MergeResolutionUnreadable {
                    table: table.to_owned(),
                    id,
                    column: column.to_owned(),
                },
            };
            self.shared.report(report);
        }
    }

    /// What a derivation found for the resolver ([`crate::resolve`]): the
    /// marks it may save, made due by a live read after the delay, and the
    /// marks found resolved.
    fn note_marks(
        &self,
        live: bool,
        space: &SpaceAddress,
        unresolved: Vec<(
            crate::merges::MarkKey,
            jazz::e2ee::MergeMarkRow,
            crate::resolve::Outcome,
        )>,
        resolved: Vec<crate::merges::MarkKey>,
    ) {
        if unresolved.is_empty() && resolved.is_empty() {
            return;
        }
        let now = self.shared.now();
        let mut merges = self.shared.merges.borrow_mut();
        for key in &resolved {
            merges.resolver.resolved(key);
        }
        for (key, row, outcome) in unresolved {
            let jitter = if live {
                self.shared.resolution_jitter()
            } else {
                Default::default()
            };
            merges.resolver.observe(
                crate::resolve::Seen {
                    key,
                    row,
                    space: space.clone(),
                    outcome,
                },
                live,
                now,
                jitter,
            );
        }
    }

    fn stage_write_root(
        &self,
        address: &SpaceAddress,
        key: &WriteKey<'_>,
        rows: &mut Vec<(String, RowUuid, BTreeMap<String, Value>)>,
    ) -> Result<Option<String>, SealError> {
        // The key is this device's own creation, not yet accepted: the
        // write stages its prepared root, once (protocol §3.2, §5.4). The
        // root's ID, if it staged it.
        if matches!(key.mark(), KeyMark::Unpublished { .. }) {
            let mut creations = self.shared.creations.borrow_mut();
            if creations
                .prepared
                .get(address)
                .is_some_and(|root| root.id == key.root_id())
            {
                let root = creations.prepared.remove(address).expect("checked above");
                let row = uuid::Uuid::parse_str(&root.id)
                    .map_err(|_| SealError::Refused(rejected("a space root's ID is not a UUID")))?;
                let cells = root.cells().ok_or_else(|| {
                    SealError::Refused(rejected("a space root's IDs are not UUIDs"))
                })?;
                rows.push((SPACE_ROOTS.to_owned(), RowUuid(row), cells));
                creations.staged.insert(root.id.clone());
                return Ok(Some(root.id));
            }
        }
        Ok(None)
    }

    fn plan(&self, table: &str) -> Option<&TablePlan> {
        self.shared.plans.get(table)
    }

    fn address(keys: &KeyState, plan: &TablePlan, identifier: &str) -> Result<SpaceAddress, Error> {
        let catalogue = keys.catalogue.as_ref().ok_or_else(not_observed)?;
        SpaceAddress::new(catalogue.table(&plan.entry.scope)?, identifier)
            .map_err(|_| rejected("an encrypted row's space is not a row ID"))
    }

    /// Ask the binding to serve pending removals and rotate before choosing
    /// the write key. A write that `creates` its row is stored first where
    /// this device holds a key for it: its commit waits for the same check
    /// (protocol §5.4).
    fn check_rotation(&self, address: &SpaceAddress, creates: bool) -> Result<(), SealError> {
        // The space joins the watch of its member accounts, and an update
        // of theirs the runtime has not served yet is taken now.
        self.shared.note_write(address);
        self.shared.notice_member_changes();
        let mut keys = self.shared.keys.borrow_mut();
        let tried = keys.rotation_tried.remove(&(None, address.clone()));
        if !tried && waits_for_rotation(&self.shared, &keys, address) {
            if creates && self.shared.commits_wait() && self.row_key(&keys, address).is_ok() {
                return Ok(());
            }
            return Err(SealError::Pending(E2eeRefusal::NeedsKey {
                space: db_address(address),
            }));
        }
        Ok(())
    }

    /// The key a new row of `address` is stored under. Its commit waits
    /// until the authority was asked about that key, so one that may not be
    /// the space's does online too, as offline ([`write_key`]).
    fn row_key<'k>(
        &self,
        keys: &'k KeyState,
        address: &SpaceAddress,
    ) -> Result<WriteKey<'k>, SealError> {
        let commits_wait = self.shared.commits_wait();
        write_key(keys, &self.shared.creations.borrow(), commits_wait, address).or_else(|error| {
            let creations = self.shared.creations.borrow();
            (keys.held.accepted_key(address))
                .or_else(|| keys.held.undecided_key(address))
                .or_else(|| keys.held.refused_key(address))
                // The runtime abandons a root whose write failed first.
                .filter(|key| commits_wait && !creations.dropped.contains(key.root_id()))
                .ok_or(error)
        })
    }
}

/// Whether a write to `address` waits for a rotation before it is given the
/// key this device holds (protocol §3.5): online, with the space marked for
/// rotation, a removal queued, or a mark this runtime has not evaluated.
/// Such a write either rotates first or is granted the held key after the
/// device document is read (§6.4), never sealed under it at once.
pub(crate) fn waits_for_rotation(shared: &Shared, keys: &KeyState, address: &SpaceAddress) -> bool {
    let removal = !shared.member_removals.borrow().is_empty();
    // A key of a space whose mark this runtime has not evaluated may be
    // one a removed device holds (see `KeyState::needs_evaluation`): the
    // runtime reads the space first. Only a creation this run prepared
    // or staged is new to everyone; a key held `unpublished` from an
    // earlier run may be the space's accepted root, settled later.
    let unevaluated = keys.needs_evaluation(address)
        && match keys
            .held
            .write_key(address, keys.creation_refused.contains(address))
        {
            WriteChoice::Key(key) => {
                let creations = shared.creations.borrow();
                let created_here = matches!(key.mark(), KeyMark::Unpublished { .. })
                    && (creations.staged.contains(key.root_id())
                        || creations
                            .prepared
                            .get(address)
                            .is_some_and(|root| root.id == key.root_id()));
                !created_here
            }
            _ => false,
        };
    keys.online && (keys.rotation_pending.contains_key(address) || removal || unevaluated)
}

/// The key a write to `address` seals under, or the reason it cannot yet
/// (protocol §3.2, §5.1). The key of a root whose staging was `dropped`, or
/// whose transaction was `refused`, is not used: the runtime abandons or
/// settles that creation first.
///
/// Where `commits_wait` for a settled key (§5.4), a creation the authority
/// refused still takes writes: they stay here until the space has a key, as
/// those made before the refusal do.
pub(crate) fn write_key<'k>(
    keys: &'k KeyState,
    creations: &crate::state::Creations,
    commits_wait: bool,
    address: &SpaceAddress,
) -> Result<WriteKey<'k>, SealError> {
    let space = || db_address(address);
    match keys
        .held
        .write_key(address, keys.creation_refused.contains(address))
    {
        WriteChoice::Key(key)
            if matches!(key.mark(), KeyMark::Unpublished { .. })
                && creations.dropped.contains(key.root_id()) =>
        {
            Err(SealError::Pending(E2eeRefusal::NeedsKey { space: space() }))
        }
        // The transaction that carried the root was refused, and the
        // runtime settles the creation before the next attempt. Only a
        // refusal of the root itself stops automatic creation.
        WriteChoice::Key(key)
            if matches!(key.mark(), KeyMark::Unpublished { .. })
                && let Some(error) = creations.refused.get(key.root_id()) =>
        {
            if error.reason != Some(Reason::AuthorizationDenied) {
                Err(SealError::Pending(E2eeRefusal::NeedsKey { space: space() }))
            } else if commits_wait {
                Ok(key)
            } else {
                Err(SealError::Pending(E2eeRefusal::SpacePending {
                    space: space(),
                }))
            }
        }
        WriteChoice::Key(key) => Ok(key),
        WriteChoice::NeedsKey => Err(SealError::Pending(E2eeRefusal::NeedsKey { space: space() })),
        WriteChoice::SpacePending => keys
            .held
            .refused_key(address)
            .filter(|_| commits_wait)
            .ok_or_else(|| SealError::Pending(E2eeRefusal::SpacePending { space: space() })),
        // Competing roots. If none is settled, the write waits here for the
        // one that counts. Otherwise the runtime reads the chain and tries
        // again; offline it cannot, and the write waits here under the one
        // that was accepted, if that is certain (protocol §3.2, §5.4).
        WriteChoice::NeedsChainRead => keys
            .held
            .undecided_key(address)
            .or_else(|| (keys.held.accepted_key(address)).filter(|_| !keys.online))
            .filter(|_| commits_wait)
            .ok_or_else(|| {
                let space = space();
                SealError::Pending(if keys.online {
                    E2eeRefusal::NeedsKey { space }
                } else {
                    E2eeRefusal::SpacePending { space }
                })
            }),
    }
}

/// Whether `cell` holds the value a migration gave rows stored before
/// `column` existed ([`ReadSite::is_lens_default`]), an optional stored
/// column's cell compared without its nullable wrapper.
fn lens_supplied(site: &ReadSite<'_>, column: &str, cell: &Value) -> bool {
    let Some(default) = site.lens_defaults.get(column) else {
        return false;
    };
    match cell {
        Value::Nullable(Some(inner)) => **inner == *default || cell == default,
        _ => cell == default,
    }
}

/// One streamed value: the routing record and header, then the sealed
/// source bytes, then the final record.
struct Sealer {
    writer: Box<dyn StreamWriter>,
    prefix: Vec<u8>,
}

impl StreamSealer for Sealer {
    fn push(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, Error> {
        let mut out = std::mem::take(&mut self.prefix);
        self.writer
            .update(plaintext, &mut out)
            .map_err(|error| failed(error.into()))?;
        Ok(out)
    }

    fn finish(self: Box<Self>) -> Result<Vec<u8>, Error> {
        let mut out = self.prefix;
        self.writer
            .finish(&mut out)
            .map_err(|error| failed(error.into()))?;
        Ok(out)
    }
}

/// The space root `op` inserts.
fn root_of(op: &WireOp) -> Option<String> {
    match &op.write {
        WireWrite::Insert { table, row, .. } if logical(table) == SPACE_ROOTS => {
            Some(uuid::Uuid::from_bytes(*row).to_string())
        }
        _ => None,
    }
}

/// Why a commit that waited for the key of `space` is refused.
fn no_member(space: &SpaceAddress) -> Error {
    Error::with_reason(
        ErrorCode::WriteRejected,
        Reason::AuthorizationDenied,
        format!(
            "the write waited for the key of a space this account is not a member of: `{}`",
            space.identifier
        ),
    )
}

/// The rows `ops` write.
fn written_rows(ops: &[WireOp]) -> BTreeSet<[u8; 16]> {
    ops.iter()
        .filter_map(|op| match &op.write {
            WireWrite::Insert { row, .. }
            | WireWrite::Update { row, .. }
            | WireWrite::Restore { row, .. }
            | WireWrite::Upsert { row, .. } => Some(*row),
            _ => None,
        })
        .collect()
}

impl Hooks {
    /// As before a write ([`Self::check_rotation`]): the spaces whose key
    /// `ops` may be sealed again under join the watch of their members, and a
    /// change the runtime has not served yet is taken now.
    fn notice_before_reseal(&self, ops: &[WireOp], names: &AppNames<'_>) {
        let spaces: BTreeSet<SpaceAddress> = {
            let keys = self.shared.keys.borrow();
            ops.iter()
                .flat_map(|op| self.epochs(&op.write, names))
                .filter_map(|epoch| held_epoch(&keys, epoch))
                .filter(|(space, depth)| space.mark(*depth) == Some(&KeyMark::Refused))
                .map(|(space, _)| space.address().clone())
                .collect()
        };
        if spaces.is_empty() {
            return;
        }
        for space in &spaces {
            self.shared.note_write(space);
        }
        self.shared.notice_member_changes();
    }

    /// The keys the sealed cells of `write` name.
    fn epochs<'w>(&self, write: &'w WireWrite, names: &AppNames<'_>) -> BTreeSet<&'w str> {
        let (table, lists) = match write {
            WireWrite::Insert { table, cells, .. }
            | WireWrite::Update { table, cells, .. }
            | WireWrite::Restore {
                table,
                cells: Some(cells),
                ..
            } => (table, vec![cells]),
            WireWrite::Upsert {
                table,
                cells,
                created,
                ..
            } => (table, vec![cells, created]),
            _ => return BTreeSet::new(),
        };
        let Some(plan) = names.table(table).and_then(|table| self.plan(table)) else {
            return BTreeSet::new();
        };
        lists
            .into_iter()
            .flatten()
            .filter(|(name, _)| {
                names
                    .column(table, name)
                    .is_some_and(|name| plan.columns.contains_key(name))
            })
            .filter_map(|(_, value)| match unwrap_optional(value) {
                Some(Value::Bytes(stored)) => read_stored_record(stored).ok(),
                _ => None,
            })
            .map(|record| record.epoch_id)
            .collect()
    }

    /// What becomes of a commit of `ops` now: see [`E2eeHooks::upload`].
    fn verdict(&self, ops: &[WireOp], names: &AppNames<'_>, may_have_gone: bool) -> Upload {
        let keys = self.shared.keys.borrow();
        let creations = self.shared.creations.borrow();
        let mut uploads = self.shared.uploads.borrow_mut();
        let own: BTreeSet<String> = ops.iter().filter_map(root_of).collect();
        let new_rows = stored_rows(ops);
        // A root another tab of this device made.
        if !uploads.loopless
            && let Some(root) = own.iter().find(|root| keys.held.space(root).is_none())
        {
            uploads.seek(root);
            return Upload::WaitForUnknownKey;
        }
        let (mut wait, mut reseal, mut free) = (None, None, BTreeSet::new());
        // Spaces only another member can make a key for.
        let mut told = BTreeSet::new();
        let epochs: BTreeSet<&str> = ops
            .iter()
            .flat_map(|op| self.epochs(&op.write, names))
            .collect();
        for epoch in epochs {
            let Some((space, depth)) = held_epoch(&keys, epoch) else {
                // Whether anyone else has the key cannot be told: its record
                // was lost, or the local keys were erased.
                if uploads.loopless {
                    continue;
                }
                uploads.seek(epoch);
                return Upload::WaitForUnknownKey;
            };
            let address = space.address();
            match space.mark(depth) {
                // One that goes up with this commit lost while it waited.
                Some(KeyMark::Refused) if !uploads.loopless || !own.contains(space.root_id()) => {}
                // One another tab may still hand over, but nobody here waits
                // for: what is sealed under it gets the key the space has by
                // then.
                _ if keys.held.is_given_up(space) && !own.contains(space.root_id()) => {}
                // The root goes up with this commit, which may create its
                // space.
                _ if own.contains(space.root_id()) => {
                    uploads.with_rows.insert(space.root_id().to_owned());
                    continue;
                }
                Some(KeyMark::Unpublished { .. }) if !uploads.loopless => {
                    if uploads.untold.contains(space.root_id()) {
                        let rows = written_rows(ops);
                        if uploads.refused_in(address, space.root_id(), rows) == Some(true) {
                            return Upload::Refuse(no_member(address));
                        }
                    }
                    // A root of this run asks once it has its fate.
                    if !creations.staged.contains(space.root_id()) {
                        uploads.wait(address, space.root_id(), WaitsFor::Fate);
                    }
                    wait.get_or_insert(address);
                    continue;
                }
                _ => {
                    let checks = !uploads.loopless && !may_have_gone && !new_rows.is_empty();
                    let from_elsewhere = checks && !new_rows.is_subset(&uploads.stored_here);
                    if checks
                        && (!keys.online
                            || from_elsewhere
                            || waits_for_rotation(&self.shared, &keys, address))
                        && !uploads.rotation_failed_for(address, &new_rows)
                        && (!uploads.checked_for(address, &new_rows)
                            || keys.rotation_pending.contains_key(address))
                    {
                        // The row was stored before its key was checked.
                        uploads.wait(address, space.root_id(), WaitsFor::Rotation);
                        // The same pass tells who holds the key.
                        if self.shared.unshared(space, &uploads) {
                            uploads.wait(address, space.root_id(), WaitsFor::Member);
                        }
                        wait.get_or_insert(address);
                    } else if !uploads.loopless && self.shared.unshared(space, &uploads) {
                        uploads.wait(address, space.root_id(), WaitsFor::Member);
                        // Not sent yet, it need not go up under a key whose
                        // rotation failed: that is tried again.
                        if let Some(failed) = uploads.rotation_failed.get_mut(address) {
                            failed.retain(|row| !new_rows.contains(row));
                        }
                        wait.get_or_insert(address);
                    } else if checks && depth < newest_held(space) {
                        reseal.get_or_insert(address);
                    } else {
                        free.insert(address);
                    }
                    continue;
                }
            }
            let refused = uploads.refused_in(address, space.root_id(), written_rows(ops));
            if refused == Some(false) {
                wait.get_or_insert(address);
                continue;
            }
            if refused == Some(true) {
                return Upload::Refuse(no_member(address));
            }
            match real_key(&keys, address) {
                Some(key)
                    if uploads.loopless
                        || !keys
                            .held
                            .space(key.root_id())
                            .is_some_and(|space| self.shared.unshared(space, &uploads)) =>
                {
                    // Sealing is a new use of the key: a rotation goes first
                    // where one goes ahead of a write.
                    if !uploads.loopless
                        && (!keys.online || waits_for_rotation(&self.shared, &keys, address))
                        && !uploads.rotation_failed_for(address, &written_rows(ops))
                    {
                        uploads.wait(address, key.root_id(), WaitsFor::Rotation);
                        wait.get_or_insert(address);
                    } else {
                        reseal.get_or_insert(address);
                    }
                }
                key => {
                    // The space's own root may be this account's, made on
                    // another device: then it lacks a member.
                    match key {
                        Some(key) => uploads.wait(address, key.root_id(), WaitsFor::Member),
                        None => {
                            uploads.wait(address, space.root_id(), WaitsFor::Key);
                            if keys.creation_refused.contains(address) {
                                told.insert(address);
                            }
                        }
                    }
                    wait.get_or_insert(address);
                }
            }
        }
        // Those that lost go up with their commit all the same: until it is
        // accepted, a read of the space's roots leaves them out.
        if !uploads.loopless {
            for root in &own {
                if let Some(space) = keys.held.space(root)
                    && space.mark(0) == Some(&KeyMark::Refused)
                {
                    let lost = uploads.lost_roots.entry(space.address().clone());
                    lost.or_default().insert(root.clone());
                }
            }
        }
        for space in told {
            if !uploads.unchecked.contains_key(space) {
                self.shared.tell_writes_wait(space);
            }
        }
        if !uploads.loopless
            && let Some(space) = own
                .iter()
                .filter_map(|root| keys.held.space(root))
                .find(|root| {
                    !creates_space(ops, root.address())
                        && !uploads.looked.contains(root.root_id())
                        && root.mark(0) != Some(&KeyMark::Refused)
                })
        {
            let (address, root) = (space.address(), space.root_id());
            if may_have_gone {
                uploads.may_have_gone.insert(root.to_owned());
            }
            let unlooked = uploads.unlooked.entry(address.clone()).or_default();
            unlooked.insert(root.to_owned());
            uploads.wait(address, root, WaitsFor::Look);
            return Upload::Wait(db_address(address));
        }
        if let Some(space) = wait {
            return Upload::Wait(db_address(space));
        }
        for space in free {
            uploads.waiting.retain(|(waits, ..)| waits != space);
            let mut published = self.shared.published.borrow_mut();
            published.forget_event(&writes_wait_event(space));
        }
        reseal.map_or(Upload::Send, |space| Upload::Reseal(db_address(space)))
    }
}

/// Whether `ops` create the row that is `space`: nobody else can have made a
/// key for it.
fn creates_space(ops: &[WireOp], space: &SpaceAddress) -> bool {
    ops.iter().any(|op| {
        matches!(&op.write, WireWrite::Insert { table, row, .. }
            if logical(table) != SPACE_ROOTS
                && uuid::Uuid::from_bytes(*row).to_string() == space.identifier)
    })
}

/// The depth of the newest key of `space` this device holds.
fn newest_held(space: &jazz_e2ee::protocol::content::HeldSpace) -> usize {
    let live = space.held().filter(|(_, mark)| **mark != KeyMark::Refused);
    live.map(|(depth, _)| depth).max().unwrap_or(0)
}

/// The rows `ops` store that may be new to the authority.
fn stored_rows(ops: &[WireOp]) -> BTreeSet<[u8; 16]> {
    ops.iter()
        .filter_map(|op| match &op.write {
            WireWrite::Insert { row, .. } | WireWrite::Upsert { row, .. } => Some(*row),
            _ => None,
        })
        .collect()
}

/// A name as the app's schema has it: a stored one may end in `~hash`.
pub(crate) fn logical(name: &str) -> &str {
    name.split_once('~').map_or(name, |(name, _)| name)
}

/// The held space of version `epoch`, and the version's depth in it.
fn held_epoch<'k>(
    keys: &'k KeyState,
    epoch: &str,
) -> Option<(&'k jazz_e2ee::protocol::content::HeldSpace, usize)> {
    keys.held
        .spaces()
        .iter()
        .find_map(|space| Some((space, space.depth_of(epoch)?)))
}

/// The key of the space's own chain a write to `address` seals under, if
/// this device holds one the authority accepted.
fn real_key<'k>(keys: &'k KeyState, address: &SpaceAddress) -> Option<WriteKey<'k>> {
    match keys.held.write_key(address, true) {
        WriteChoice::Key(key) if *key.mark() == KeyMark::Published => Some(key),
        _ => None,
    }
}

/// Puts `bytes` where `cell` holds its own, in the same wrappers.
fn replace_bytes(cell: Option<&mut Value>, bytes: Vec<u8>) {
    let Some(mut cell) = cell else {
        return;
    };
    while let Value::Nullable(Some(inner)) = cell {
        cell = inner;
    }
    *cell = Value::Bytes(bytes);
}

impl E2eeHooks for Hooks {
    fn declarations(&self) -> &E2eeDeclarations {
        &self.declarations
    }

    /// A runtime is built from the declarations `load_client_encrypted`
    /// returns for an encrypted app, which name no table for a version that
    /// keeps Jazz's system tables without declaring an encrypted column.
    fn built_from_encrypted_app(&self) -> bool {
        true
    }

    fn seal_write(&self, write: &mut WriteCells<'_>) -> Result<(), SealError> {
        // A member row this client adds or changes: the space is served by
        // the next pass after the write commits (protocol §3.4).
        if write.table == crate::account::rows::SPACE_MEMBERS
            && matches!(
                write.kind,
                WriteKind::Insert | WriteKind::Update | WriteKind::Upsert
            )
            && let (Some(Value::Uuid(scope)), Some(Value::Uuid(id))) =
                (write.cells.get("scopeId"), write.cells.get("identifier"))
        {
            let bound = self.shared.member_queue_bound();
            let space = SpaceAddress {
                scope_id: scope.to_string(),
                identifier: id.to_string(),
            };
            // An added account: whoever waits for the write at the global
            // tier waits for its key delivery too.
            if matches!(write.kind, WriteKind::Insert | WriteKind::Upsert)
                && let Some(Value::Uuid(account)) = write.cells.get("accountId")
            {
                self.shared.added_members.borrow_mut().add(
                    write.row,
                    crate::state::AddedMember {
                        space: space.clone(),
                        account: account.to_string(),
                    },
                    bound,
                );
            }
            // Whether another member holds the key is looked at again.
            (self.shared.uploads.borrow_mut()).forget_shared(Some(&space));
            let mut changes = self.shared.member_changes.borrow_mut();
            push_bounded(&mut changes, (write.row, space, self.shared.now()), bound);
        }
        // A member row this client deletes, a removal: the space is served
        // before the next encrypted write, so the pass sets the
        // needs-rotation mark and that write rotates first (protocol §3.4,
        // §3.5). A delete names no cells: the runtime finds the space from
        // the deleted row. The queue has no cap: a removal dropped from it
        // would lose its space's rotation, and each entry is served (and
        // leaves the queue) before the next encrypted write.
        if write.table == crate::account::rows::SPACE_MEMBERS
            && matches!(write.kind, WriteKind::Delete)
        {
            // Whose member row it was is read later.
            self.shared.uploads.borrow_mut().forget_shared(None);
            self.shared
                .member_removals
                .borrow_mut()
                .push_back((write.row, self.shared.now()));
        }
        let Some(plan) = self.plan(write.table) else {
            return Ok(());
        };
        // An explicit write of a row with encrypted text columns: the
        // row's unresolved marks are resolved at once, in a commit of their
        // own, and so are the marks this write gets (protocol §5.7,
        // "Resolving"). An insert has none yet.
        if matches!(write.kind, WriteKind::Update | WriteKind::Upsert)
            && plan.columns.values().any(|codec| codec.merge.is_some())
        {
            let now = self.shared.now();
            self.shared
                .merges
                .borrow_mut()
                .resolver
                .note_write(write.table, write.row, now);
        }
        let refused = |message: &str| SealError::Refused(rejected(message));
        if self.shared.keys.borrow().closed {
            return Err(SealError::Refused(closed()));
        }
        let space = if plan.self_space() {
            Some(write.row.0.to_string())
        } else {
            write_space(write.cells.get(&plan.entry.space), write.stored_space)?
        };
        // A write that creates its row seals every encrypted column it
        // leaves out: null for an optional column, the declared default
        // for a required one. An upsert may find the row only at the authority.
        // Keep its generated values separate so they apply only on insertion.
        let mut defaults = BTreeMap::new();
        let creates = match write.kind {
            WriteKind::Insert => true,
            WriteKind::Upsert => write.stored_space.is_none(),
            _ => false,
        };
        if creates {
            for (name, codec) in &plan.columns {
                if write.cells.contains_key(name) || write.streamed_column == Some(name) {
                    continue;
                }
                let filled = match &codec.empty {
                    Some(empty) => Some(empty.clone()),
                    None if write.streamed_column.is_some() => {
                        return Err(refused(&format!(
                            "a streamed row requires encrypted column `{}.{name}`",
                            write.table
                        )));
                    }
                    None => None,
                };
                if let Some(value) = filled {
                    defaults.insert(name.clone(), value);
                }
            }
        }
        let encrypted: Vec<String> = write
            .cells
            .keys()
            .chain(defaults.keys())
            .filter(|name| plan.columns.contains_key(*name))
            .cloned()
            .collect();
        let encrypted_stream = write
            .streamed_column
            .is_some_and(|name| plan.columns.contains_key(name));
        if encrypted.is_empty() && !encrypted_stream {
            return Ok(());
        }
        let row_id = write.row.0.to_string();
        let identifier = space.ok_or_else(|| {
            refused(match (&write.kind, write.stored_space) {
                (WriteKind::Update, None) => {
                    "the row to update is not on this device: it was never stored here, or was \
                     deleted"
                }
                _ => "an encrypted write names its space",
            })
        })?;
        let address = Self::address(&self.shared.keys.borrow(), plan, &identifier)
            .map_err(SealError::Refused)?;
        // An encrypted upload checked for rotation before consuming its source.
        if !encrypted_stream {
            self.check_rotation(&address, creates)?;
            if creates && self.shared.commits_wait() {
                let mut uploads = self.shared.uploads.borrow_mut();
                uploads.stored_here.insert(*write.row.0.as_bytes());
            }
        }
        let keys = self.shared.keys.borrow();
        let key = if creates && !encrypted_stream {
            self.row_key(&keys, &address).inspect_err(|error| {
                if matches!(error, SealError::Pending(E2eeRefusal::NeedsKey { .. })) {
                    let mut creations = self.shared.creations.borrow_mut();
                    creations.for_rows.insert(address.clone());
                }
            })
        } else {
            write_key(
                &keys,
                &self.shared.creations.borrow(),
                self.shared.commits_wait(),
                &address,
            )
        }?;
        let catalogue = keys
            .catalogue
            .as_ref()
            .ok_or(SealError::Refused(not_observed()))?;
        let table_id = catalogue.table(write.table).map_err(SealError::Refused)?;
        let mut plaintexts = Vec::with_capacity(encrypted.len());
        let mut equalities: Vec<Option<EqualityValue>> = Vec::with_capacity(encrypted.len());
        let mut columns = Vec::with_capacity(encrypted.len());
        for name in &encrypted {
            let codec = &plan.columns[name];
            let value = write.cells.get(name).unwrap_or_else(|| &defaults[name]);
            let wrong_type = || refused("an encrypted cell takes its column's plaintext type");
            plaintexts.push(Zeroizing::new(codec.encode(value).ok_or_else(wrong_type)?));
            equalities.push(match codec.equality {
                Some(_) => Some(codec.equality_value(value).ok_or_else(wrong_type)?),
                None => None,
            });
            columns.push(column(catalogue, write.table, name, codec).map_err(SealError::Refused)?);
        }
        let inputs: Vec<CellInput<'_>> = columns
            .iter()
            .zip(&plaintexts)
            .zip(&equalities)
            .map(|((column, value), equality)| CellInput {
                column: *column,
                value,
                equality: equality.as_ref(),
            })
            .collect();
        let suite = self
            .shared
            .registry
            .select(&self.shared.selected)
            .map_err(|error| SealError::Refused(failed(ContentError::from(error))))?;
        let row = RowTarget {
            domain: &self.shared.content,
            space: &address,
            table_id,
            row_id: &row_id,
        };
        let sealed = seal_cells(
            &suite,
            &key,
            &row,
            &inputs,
            &mut **self.shared.random.borrow_mut(),
        )
        .map_err(|error| SealError::Refused(failed(error)))?;
        for (name, cell) in encrypted.iter().zip(sealed.cells) {
            let cells = if write.kind == WriteKind::Upsert && defaults.contains_key(name) {
                &mut *write.insert_only
            } else {
                &mut *write.cells
            };
            cells.insert(name.clone(), Value::Bytes(cell.stored));
            if let Some(token) = cell.equality_token {
                cells.insert(format!("__e2ee_eq_{name}"), Value::Bytes(token));
            }
        }
        // A write that stages the space's root (this device's own
        // creation): a wait for it at the global tier also waits for the key
        // delivery to the space's members. A stream stages it when its
        // upload publishes; until then the mark names a root not stored yet,
        // which no wait finds.
        let mark = |root_id: String| crate::state::RootWrite {
            space: address.clone(),
            root_id,
            alone: false,
            tx: None,
        };
        // Its root went up alone, ahead of it.
        if self
            .shared
            .creations
            .borrow_mut()
            .alone
            .remove(key.root_id())
        {
            self.shared.added_members.borrow_mut().root_written(
                write.row,
                crate::state::RootWrite {
                    alone: true,
                    ..mark(key.root_id().to_owned())
                },
            );
        }
        if write.streamed_column.is_some() {
            if matches!(key.mark(), KeyMark::Unpublished { .. })
                && self
                    .shared
                    .creations
                    .borrow()
                    .prepared
                    .get(&address)
                    .is_some_and(|root| root.id == key.root_id())
            {
                self.shared
                    .added_members
                    .borrow_mut()
                    .root_written(write.row, mark(key.root_id().to_owned()));
            }
            write.stream_root = Some(key.root_id().to_owned());
            return Ok(());
        }
        if let Some(root_id) = self.stage_write_root(&address, &key, write.companion_rows)? {
            self.shared
                .added_members
                .borrow_mut()
                .root_written(write.row, mark(root_id));
        }
        Ok(())
    }

    fn claim_stream_companions(
        &self,
        table: &str,
        space: Option<&Value>,
        root: Option<&str>,
        rows: &mut Vec<(String, RowUuid, BTreeMap<String, Value>)>,
    ) -> Result<(), SealError> {
        let keys = self.shared.keys.borrow();
        if keys.closed {
            return Err(SealError::Refused(closed()));
        }
        let Some(root) = root else {
            return Ok(());
        };
        let id = identifier(space)
            .ok()
            .flatten()
            .ok_or_else(|| SealError::Refused(rejected("an encrypted write names its space")))?;
        let address = Self::address(&keys, self.plan(table).expect("sealed table"), &id)
            .map_err(SealError::Refused)?;
        let key = write_key(
            &keys,
            &self.shared.creations.borrow(),
            self.shared.commits_wait(),
            &address,
        )?;
        if key.root_id() != root {
            return Err(SealError::Refused(rejected(
                "the space root changed during the upload",
            )));
        }
        self.stage_write_root(&address, &key, rows).map(|_| ())
    }

    /// A space root a write staged and the database dropped: its creation
    /// did not happen, and the runtime abandons it before the next write.
    fn companions_dropped(&self, rows: &[(String, RowUuid)]) {
        let mut creations = self.shared.creations.borrow_mut();
        let mut dropped = BTreeSet::new();
        for (table, row) in rows {
            let id = row.0.to_string();
            if table == SPACE_ROOTS {
                dropped.insert(id.clone());
                if creations.staged.remove(&id) {
                    creations.dropped.insert(id);
                }
            }
        }
        // The writes that staged them stored no root: a wait for them has
        // no members to wait for.
        self.shared
            .added_members
            .borrow_mut()
            .roots_dropped(&dropped);
    }

    fn transaction_refused(&self, ops: &[WireOp], error: &Error) {
        let keys = self.shared.keys.borrow();
        let mut creations = self.shared.creations.borrow_mut();
        for op in ops {
            if let WireWrite::Insert { table, row, .. } = &op.write
                && table == SPACE_ROOTS
            {
                let id = uuid::Uuid::from_bytes(*row).to_string();
                if let Some(space) = keys
                    .held
                    .space(&id)
                    .filter(|space| crate::spaces::has_unpublished(space))
                {
                    creations.refused.insert(id, error.clone());
                    // Commits sealed under its key wait for the space's own:
                    // the runtime gets it, or tells the app.
                    self.shared.uploads.borrow_mut().request(space.address());
                }
            }
        }
    }

    fn committed(&self, tx: jazz::tx::TxId, rows: &[RowUuid]) {
        let id = || jazz::model::transaction::TransactionId::from_committed_tx(tx).to_string();
        let mut added = self.shared.added_members.borrow_mut();
        for row in rows {
            added.root_write_committed(*row, id);
        }
    }

    fn insert_accepted(&self, table: &str, row: RowUuid) {
        let mut uploads = self.shared.uploads.borrow_mut();
        match logical(table) {
            SPACE_ROOTS => {
                let row = row.0.to_string();
                let keys = self.shared.keys.borrow();
                if let Some(space) = keys.held.space(&row) {
                    uploads.request(space.address());
                    uploads.went(space.address(), &row);
                    if let Some(lost) = uploads.lost_roots.get_mut(space.address()) {
                        lost.remove(&row);
                    }
                }
            }
            SPACE_MEMBERS => {
                // Passes over the space left the member out.
                if let Some(space) = uploads.members.remove(&row) {
                    uploads.request(&space);
                    uploads.members_went.insert(space);
                }
            }
            _ => {}
        }
    }

    fn asked_no_longer(&self, ops: &[WireOp]) {
        let keys = self.shared.keys.borrow();
        let mut uploads = self.shared.uploads.borrow_mut();
        for root in ops.iter().filter_map(root_of) {
            if let Some(space) = keys.held.space(&root)
                && uploads.went(space.address(), &root)
            {
                uploads.request(space.address());
            }
        }
    }

    fn may_hold_uploads(&self) -> bool {
        let keys = self.shared.keys.borrow();
        let uploads = self.shared.uploads.borrow();
        // Any commit may name a key this device does not hold.
        !uploads.loopless
            || keys
                .held
                .spaces()
                .iter()
                .any(|space| space.held().any(|(_, mark)| *mark != KeyMark::Published))
    }

    fn seals(&self, table: &str, column: &str) -> bool {
        self.plan(table).is_some_and(|plan| {
            plan.columns.contains_key(column) || is_equality_token_column(Some(&plan.entry), column)
        })
    }

    fn upload(&self, ops: &[WireOp], names: &AppNames<'_>, may_have_gone: bool) -> Upload {
        self.notice_before_reseal(ops, names);
        let mut verdict = self.verdict(ops, names, may_have_gone);
        let rows = stored_rows(ops);
        if !rows.is_empty() && matches!(verdict, Upload::Send | Upload::Reseal(_)) {
            // This runtime may have received a change of the members and not
            // served it yet. Only now: taken in during a check, one would
            // have that check repeated.
            self.shared.notice_member_changes();
            verdict = self.verdict(ops, names, may_have_gone);
        }
        if matches!(verdict, Upload::Send) {
            let mut uploads = self.shared.uploads.borrow_mut();
            uploads.stored_here.retain(|row| !rows.contains(row));
        }
        verdict
    }

    fn reseal(&self, ops: &mut [WireOp], names: &AppNames<'_>) -> Result<bool, Error> {
        #[cfg(any(test, feature = "testing"))]
        {
            let mut uploads = self.shared.uploads.borrow_mut();
            if uploads.fail_reseals > 0 {
                uploads.fail_reseals -= 1;
                let told = "sealing again failed for the test";
                return Err(Error::new(ErrorCode::NotObserved, told));
            }
        }
        let keys = self.shared.keys.borrow();
        let Some(catalogue) = keys.catalogue.as_ref() else {
            return Ok(false);
        };
        let suite = self
            .shared
            .registry
            .select(&self.shared.selected)
            .map_err(|error| failed(ContentError::from(error)))?;
        let mut lookups = KeyLookups::new(&keys.held);
        let stores_a_row = !stored_rows(ops).is_empty();
        let mut resealed = BTreeSet::new();
        let rows = written_rows(ops);
        for op in ops {
            let (table, row, lists) = match &mut op.write {
                WireWrite::Insert {
                    table, row, cells, ..
                }
                | WireWrite::Update {
                    table, row, cells, ..
                }
                | WireWrite::Restore {
                    table,
                    row,
                    cells: Some(cells),
                    ..
                } => (table, row, vec![cells]),
                WireWrite::Upsert {
                    table,
                    row,
                    cells,
                    created,
                    ..
                } => (table, row, vec![cells, created]),
                _ => continue,
            };
            let stored_table = &*table;
            let Some((table, plan)) = names
                .table(stored_table)
                .and_then(|table| Some((table, self.plan(table)?)))
            else {
                continue;
            };
            let row_id = uuid::Uuid::from_bytes(*row).to_string();
            let table_id = catalogue.table(table)?;
            for cells in lists {
                let columns: Vec<String> = cells.keys().cloned().collect();
                for stored_name in columns {
                    let Some((name, codec)) = names
                        .column(stored_table, &stored_name)
                        .and_then(|name| Some((name, plan.columns.get(name)?)))
                    else {
                        continue;
                    };
                    let Some(Value::Bytes(stored)) =
                        cells.get(&stored_name).and_then(unwrap_optional)
                    else {
                        continue;
                    };
                    let Ok(record) = read_stored_record(stored) else {
                        continue;
                    };
                    let Some((space, depth)) = held_epoch(&keys, record.epoch_id) else {
                        continue;
                    };
                    if space.mark(depth) == Some(&KeyMark::Published)
                        && !(stores_a_row && depth < newest_held(space))
                    {
                        continue;
                    }
                    let Some(key) = real_key(&keys, space.address()) else {
                        return Ok(false);
                    };
                    resealed.insert(space.address());
                    let target = RowTarget {
                        domain: &self.shared.content,
                        space: space.address(),
                        table_id,
                        row_id: &row_id,
                    };
                    let sealed_as = column(catalogue, table, name, codec)?;
                    let streamed = record.kind == RecordKind::Stream;
                    let Opened::Value(value) = open_cell_with(
                        &mut lookups,
                        &self.shared.registry,
                        &target,
                        &sealed_as,
                        stored,
                    )
                    .map_err(failed)?
                    else {
                        return Err(rejected(format!(
                            "`{table}.{name}` cannot be opened to encrypt it again"
                        )));
                    };
                    let decoded = if streamed {
                        Some(Value::Bytes(value.to_vec()))
                    } else {
                        codec.decode(&value)
                    }
                    .ok_or_else(|| {
                        rejected(format!("`{table}.{name}` does not hold its column's type"))
                    })?;
                    let value = if streamed {
                        Zeroizing::new(codec.encode(&decoded).ok_or_else(|| {
                            rejected(format!("`{table}.{name}` does not hold its column's type"))
                        })?)
                    } else {
                        value
                    };
                    let equality = codec.equality.and_then(|_| codec.equality_value(&decoded));
                    let sealed = seal_cells(
                        &suite,
                        &key,
                        &target,
                        &[CellInput {
                            column: sealed_as,
                            value: &value,
                            equality: equality.as_ref(),
                        }],
                        &mut **self.shared.random.borrow_mut(),
                    )
                    .map_err(failed)?;
                    let cell = sealed
                        .cells
                        .into_iter()
                        .next()
                        .expect("one cell was sealed");
                    replace_bytes(cells.get_mut(&stored_name), cell.stored);
                    if let Some(token) = cell.equality_token {
                        let column = equality_column(name);
                        let at = cells
                            .keys()
                            .find(|key| names.column(stored_table, key) == Some(&column))
                            .cloned();
                        replace_bytes(at.and_then(|at| cells.get_mut(&at)), token);
                    }
                }
            }
        }
        let mut uploads = self.shared.uploads.borrow_mut();
        for space in resealed {
            if let Some(failed) = uploads.rotation_failed.get_mut(space) {
                failed.retain(|row| !rows.contains(row));
            }
        }
        Ok(true)
    }

    fn open_rows(
        &self,
        site: &ReadSite<'_>,
        rows: &mut Vec<CurrentRow>,
    ) -> Result<OpenOutcome, Error> {
        let mut outcome = OpenOutcome::default();
        let Some(plan) = self.plan(site.table) else {
            return Ok(outcome);
        };
        if rows.is_empty() {
            return Ok(outcome);
        }
        let keys = self.shared.keys.borrow();
        if keys.closed {
            return Err(closed());
        }
        // Aggregate results contain no encrypted cells. An output alias can
        // share the name of an encrypted column in the source table.
        if site.query.aggregate.is_some() {
            return Ok(outcome);
        }
        let catalogue = keys.catalogue.as_ref().ok_or_else(not_observed)?;
        let table_id = catalogue.table(site.table)?;
        let report = |outcome: &mut OpenOutcome, unreadable: Unreadable| {
            self.shared.report(Report::Unreadable(unreadable.clone()));
            outcome.unreadable.push(unreadable);
        };
        // The held keys are borrowed for the whole read, so each epoch's
        // keys are looked up once for all its cells.
        let mut lookups = KeyLookups::new(&keys.held);
        let mut kept = Vec::with_capacity(rows.len());
        for mut row in rows.drain(..) {
            let row_uuid: RowUuid = row.row_uuid();
            let row_id = row_uuid.0.to_string();
            let accepted = row.seq().accepted();
            // A read that selects no encrypted column has nothing to open
            // and needs no space.
            if !plan.columns.keys().any(|name| row.cell(name).is_some()) {
                kept.push(row);
                continue;
            }
            let identifier = match plan.self_space() {
                true => Some(row_id.clone()),
                false => identifier(row.cell(&plan.entry.space).as_ref())
                    .ok()
                    .flatten(),
            };
            let Some(address) = identifier.and_then(|id| Self::address(&keys, plan, &id).ok())
            else {
                report(
                    &mut outcome,
                    Unreadable {
                        table: site.table.to_owned(),
                        id: Some(row_uuid),
                        column: Some(plan.entry.space.clone()),
                        code: UnreadableCode::InvalidCiphertext,
                        space: None,
                    },
                );
                continue;
            };
            let target = RowTarget {
                domain: &self.shared.content,
                space: &address,
                table_id,
                row_id: &row_id,
            };
            let mut readable = true;
            for (name, codec) in &plan.columns {
                let Some(cell) = row.cell(name) else {
                    continue;
                };
                // Whether a migration supplied this cell, judged on the cell
                // as stored, before it is opened.
                let lens_supplied = lens_supplied(site, name, &cell);
                if codec.equality.is_some() {
                    row.remove_cell(&equality_column(name));
                }
                // A stored cell is bytes; a physical null reads like the
                // empty value, "never written"; anything else no writer
                // could have sealed.
                let stored = match unwrap_optional(&cell) {
                    Some(Value::Bytes(bytes)) => Ok(Some(bytes.as_slice())),
                    None => Ok(None),
                    Some(_) => Err(()),
                };
                let column = column(catalogue, site.table, name, codec)?;
                // An encrypted text cell whose origin is a mark: its
                // effective value, never its value as sent (protocol §5.7,
                // `INV-E2EE-MERGE-3`).
                let derived = match site.merge_cell(&row, name) {
                    _ if codec.merge_unsupported => None,
                    None => None,
                    Some(MergeCell::Pending) => {
                        report(
                            &mut outcome,
                            Unreadable {
                                table: site.table.to_owned(),
                                id: Some(row_uuid),
                                column: Some(name.clone()),
                                code: UnreadableCode::MergePending,
                                space: Some(db_address(&address)),
                            },
                        );
                        readable = false;
                        continue;
                    }
                    Some(MergeCell::Derive(derivation)) => {
                        let mut deriver = Deriver {
                            registry: &self.shared.registry,
                            held: &keys.held,
                            target: &target,
                            column: &column,
                            codec,
                            table: site.table,
                            row: row_uuid,
                            name,
                            state: &self.shared.merges,
                            notices: Vec::new(),
                            done: Vec::new(),
                            unresolved: Vec::new(),
                            resolved: Vec::new(),
                        };
                        let effective = deriver.effective(derivation).map_err(failed)?;
                        let notices = std::mem::take(&mut deriver.notices);
                        let unresolved = std::mem::take(&mut deriver.unresolved);
                        let resolved = std::mem::take(&mut deriver.resolved);
                        self.merge_notices(site.table, row_uuid, name, &address, notices);
                        self.note_marks(site.live, &address, unresolved, resolved);
                        Some(match effective {
                            Effective::Value(value) => {
                                let value = match value {
                                    Some(text) => Value::String(text),
                                    None => Value::Nullable(None),
                                };
                                match codec.encode(&value) {
                                    Some(plaintext) => Opened::Value(Zeroizing::new(plaintext)),
                                    // Null on a required column: no value
                                    // of the column's type.
                                    None => Opened::Unreadable(DataError::InvalidCiphertext),
                                }
                            }
                            Effective::Unopened(opened) => opened,
                            Effective::Pending => {
                                report(
                                    &mut outcome,
                                    Unreadable {
                                        table: site.table.to_owned(),
                                        id: Some(row_uuid),
                                        column: Some(name.clone()),
                                        code: UnreadableCode::MergePending,
                                        space: Some(db_address(&address)),
                                    },
                                );
                                readable = false;
                                continue;
                            }
                        })
                    }
                };
                let opened = match (derived, stored) {
                    (Some(opened), _) => opened,
                    (None, Err(())) => Opened::Unreadable(DataError::InvalidCiphertext),
                    (None, Ok(None)) => Opened::Empty,
                    // A merge-function version this client does not
                    // implement: it can neither derive nor trust the
                    // column's values (protocol §1.5).
                    (None, Ok(Some(_))) if codec.merge_unsupported => {
                        Opened::Unreadable(DataError::UnsupportedFormat)
                    }
                    (None, Ok(Some(stored))) => open_cell_with(
                        &mut lookups,
                        &self.shared.registry,
                        &target,
                        &column,
                        stored,
                    )
                    .map_err(failed)?,
                };
                let stored = stored.ok().flatten();
                // The stored value's record, read once for what follows.
                let record = stored.and_then(|stored| read_stored_record(stored).ok());
                let streamed = record.is_some_and(|record| record.kind == RecordKind::Stream);
                let notice = |code: UnreadableCode, space: &SpaceAddress| Unreadable {
                    table: site.table.to_owned(),
                    id: Some(row_uuid),
                    column: Some(name.clone()),
                    code,
                    space: Some(db_address(space)),
                };
                let value = match opened {
                    Opened::Value(plaintext) => Some((plaintext, None)),
                    Opened::StaleSpace { value, space } => Some((value, Some(space))),
                    // Never written: the declared default, and a notice
                    // only when a writer stored the empty value (not a
                    // migration). The row is always returned.
                    Opened::Empty => match &codec.empty {
                        Some(empty) => {
                            row.set_cell(name, Some(empty.clone()), codec.value_type.clone());
                            if !lens_supplied && stored.is_some() {
                                report(&mut outcome, notice(UnreadableCode::EmptyCell, &address));
                            }
                            None
                        }
                        // A required column without a default has nothing a
                        // never written cell reads as: the row is withheld
                        // and the empty cell reported.
                        None => {
                            report(&mut outcome, notice(UnreadableCode::EmptyCell, &address));
                            readable = false;
                            None
                        }
                    },
                    Opened::Missing { epoch_id } => {
                        let space = db_address(&address);
                        // Reported once the runtime's fetch of the key has
                        // finished or failed and the version is still not
                        // held (see `E2eeClient::settle_reads`).
                        self.shared.missing(Missing {
                            table: site.table.to_owned(),
                            id: row_uuid,
                            column: name.clone(),
                            space: address.clone(),
                            epoch_id: epoch_id.clone(),
                            accepted,
                        });
                        outcome
                            .missing_reports
                            .insert(outcome.unreadable.len(), epoch_id.clone());
                        outcome
                            .unreadable
                            .push(notice(keys.missing_key_code(&address), &address));
                        outcome.missing_epochs.push((space, epoch_id));
                        readable = false;
                        None
                    }
                    Opened::Unreadable(error) => {
                        report(&mut outcome, notice(code(error), &address));
                        readable = false;
                        None
                    }
                };
                let Some((plaintext, stale)) = value else {
                    continue;
                };
                let decoded = match streamed {
                    true if codec.is_bytes => Some(Value::Bytes(plaintext.to_vec())),
                    true => None,
                    false => codec.decode(&plaintext),
                };
                let Some(decoded) = decoded else {
                    report(
                        &mut outcome,
                        notice(UnreadableCode::InvalidCiphertext, &address),
                    );
                    readable = false;
                    continue;
                };
                let decoded = match (codec.nullable, decoded) {
                    (true, Value::Nullable(inner)) => Value::Nullable(inner),
                    (true, value) => Value::Nullable(Some(Box::new(value))),
                    (false, value) => value,
                };
                row.set_cell(name, Some(decoded), codec.value_type.clone());
                // A cell that opened under the key of a refused or lost
                // creation is for the repair to rewrite (protocol §3.2).
                if let Some(record) = &record
                    && lookups.under_refused_key(&address, record.epoch_id)
                {
                    self.shared
                        .repairable
                        .note(site.table, row_uuid, &address, name);
                }
                if let Some(space) = stale {
                    report(&mut outcome, notice(UnreadableCode::StaleSpace, &space));
                }
            }
            if readable {
                kept.push(row);
            }
        }
        *rows = kept;
        Ok(outcome)
    }

    fn plan_query(&self, query: &Query) -> Result<QueryPlan, Error> {
        // Joins, reachability and inheritance compare no sealed bytes: core
        // refuses every condition of them that names an encrypted column, so
        // what reaches this hook leaves the query's own rows alone and is
        // planned like any other query of the table.
        let Some(plan) = self.plan(&query.table) else {
            return Ok(QueryPlan::Plain);
        };
        let table = query.table.as_str();
        if let Some(select) = &query.select
            && select.iter().any(|name| plan.columns.contains_key(name))
            && !plan.self_space()
            && !select.contains(&plan.entry.space)
        {
            return Err(unsupported_query(
                "encrypted columns selected without the space column",
                table,
            ));
        }
        // Core refuses every encrypted condition but a top-level `eq` of an
        // equality column with a literal, a parameter or a claim before
        // this hook runs, and again after a plain plan. What is left here:
        // the literals, which this hook turns into tokens.
        let mut searched = Vec::new();
        for (index, filter) in query.filters.iter().enumerate() {
            let Predicate::Eq(Operand::Column(name), value) = filter else {
                continue;
            };
            if !plan.columns.contains_key(name) {
                continue;
            }
            // The encrypted filter is applied after opening the rows, which
            // is too late to decide which rows contribute to an aggregate.
            if query.aggregate.is_some() {
                return Err(unsupported_query(
                    "an aggregate with an encrypted filter",
                    table,
                ));
            }
            let Operand::Literal(value) = value else {
                return Err(unsupported_query(
                    "an encrypted predicate other than eq with a value",
                    table,
                ));
            };
            searched.push((index, name.clone(), value.clone()));
        }
        if searched.is_empty() {
            return Ok(QueryPlan::Plain);
        }
        let space_column = plan.entry.space.as_str();
        let identifier = query.filters.iter().find_map(|filter| match filter {
            Predicate::Eq(Operand::Column(name), Operand::Literal(Value::Uuid(id)))
                if name == space_column =>
            {
                Some(id.to_string())
            }
            _ => None,
        });
        let Some(identifier) = identifier else {
            return Err(unsupported_query(
                "an encrypted predicate without eq on the space column",
                table,
            ));
        };
        let keys = self.shared.keys.borrow();
        if keys.closed {
            return Err(closed());
        }
        let address = Self::address(&keys, plan, &identifier)?;
        let catalogue = keys.catalogue.as_ref().ok_or_else(not_observed)?;
        let tagger = self
            .shared
            .registry
            .select(&self.shared.selected)
            .map_err(|error| failed(error.into()))?
            .equality;
        let target = TableTarget {
            domain: &self.shared.content,
            space: &address,
            table_id: catalogue.table(table)?,
        };
        let mut physical = query.clone();
        physical.limit = None;
        physical.offset = 0;
        let mut residual = Residual {
            preds: Vec::new(),
            limit: query.limit,
            offset: query.offset,
        };
        let mut epochs = Vec::new();
        let mut incomplete = false;
        let mut dropped = Vec::new();
        for (index, name, value) in searched {
            let codec = &plan.columns[&name];
            // Rows stored before a migration added the column read this
            // value but carry no token: the index would miss them silently.
            if catalogue.lens_added(table, &name) && codec.is_empty_value(&value) {
                return Err(unsupported_query(
                    &format!(
                        "eq on `{name}`, which a migration added, for the value its older \
                         rows read (its default)"
                    ),
                    table,
                ));
            }
            let equality = codec.equality_value(&value).ok_or_else(|| {
                Error::new(
                    ErrorCode::Query,
                    format!("eq on `{name}` compares a value of another type"),
                )
            })?;
            let column = column(catalogue, table, &name, codec)?;
            match plan_equality(tagger, &keys.held, &target, &column, &equality, keys.online)
                .map_err(failed)?
            {
                EqualityPlan::Tokens(tokens) => {
                    physical.filters[index] = Predicate::In(
                        Operand::Column(format!("__e2ee_eq_{name}")),
                        tokens
                            .tokens
                            .into_iter()
                            .map(|token| Operand::Literal(Value::Bytes(token)))
                            .collect(),
                    );
                    epochs.extend(tokens.epochs);
                    incomplete |= tokens.incomplete;
                }
                EqualityPlan::Offline => dropped.push(index),
                EqualityPlan::NeedsKey => {
                    return Ok(QueryPlan::NeedsKey {
                        space: db_address(&address),
                    });
                }
            }
            let mut any_of = vec![value.clone()];
            if codec.nullable {
                any_of.push(Value::Nullable(Some(Box::new(value))));
            }
            residual.preds.push(ResidualPred {
                column: name,
                any_of,
            });
        }
        for index in dropped.into_iter().rev() {
            physical.filters.remove(index);
        }
        epochs.sort();
        epochs.dedup();
        // An online plan has at least one epoch (none is `NeedsKey`) and an
        // offline one none, so the two never share a digest.
        let mut digest = Vec::new();
        for epoch in &epochs {
            digest.extend_from_slice(epoch.as_bytes());
            digest.push(b'\n');
        }
        Ok(QueryPlan::Rewritten {
            physical: Box::new(physical),
            residual,
            epochs: EpochSetId(sha256(&digest)),
            incomplete: incomplete.then(|| db_address(&address)),
        })
    }

    fn merge_annotations_received(&self, merges: &[jazz::db::MergeAnnotation]) {
        self.shared.merges.borrow_mut().note_received(merges);
    }

    fn merge_resolution_unopened(
        &self,
        table: &str,
        row: RowUuid,
        column: &str,
        key: &[u8],
        at: u64,
    ) -> bool {
        self.shared.merges.borrow().unopened(&(
            table.to_owned(),
            row,
            column.to_owned(),
            key.to_vec(),
            at,
        ))
    }

    fn take_unopened_merges(&self) -> Vec<(String, RowUuid, String, Vec<u8>, u64)> {
        std::mem::take(&mut self.shared.merges.borrow_mut().newly_unopened)
    }

    fn merge_derived(&self, table: &str, row: RowUuid, column: &str, key: &[u8], at: u64) -> bool {
        self.shared.merges.borrow().holds(&(
            table.to_owned(),
            row,
            column.to_owned(),
            key.to_vec(),
            at,
        ))
    }

    fn report_incomplete_query(&self, table: &str, space: &jazz::e2ee::SpaceAddress) {
        let code = self
            .shared
            .keys
            .borrow()
            .incomplete_query_code(&unchecked_address(space));
        self.shared.report(Report::Unreadable(Unreadable {
            table: table.to_owned(),
            id: None,
            column: None,
            code,
            space: Some(space.clone()),
        }));
    }

    fn seal_stream(&self, target: &StreamTarget<'_>) -> Result<Box<dyn StreamSealer>, SealError> {
        let refused = |message: &str| SealError::Refused(rejected(message));
        let plan = self
            .plan(target.table)
            .ok_or_else(|| refused("a streamed value of a table that is not encrypted"))?;
        let codec = plan
            .columns
            .get(target.column)
            .ok_or_else(|| refused("a streamed value of a column that is not encrypted"))?;
        if self.shared.keys.borrow().closed {
            return Err(SealError::Refused(closed()));
        }
        let row_id = target.row.0.to_string();
        let identifier = match plan.self_space() {
            true => Some(row_id.clone()),
            false => identifier(target.space)
                .map_err(|()| refused("a streamed value's space is not a row ID"))?,
        }
        .ok_or_else(|| refused("a streamed value names its space"))?;
        let address = Self::address(&self.shared.keys.borrow(), plan, &identifier)
            .map_err(SealError::Refused)?;
        self.check_rotation(&address, false)?;
        let keys = self.shared.keys.borrow();
        let key = write_key(
            &keys,
            &self.shared.creations.borrow(),
            self.shared.commits_wait(),
            &address,
        )?;
        let catalogue = keys
            .catalogue
            .as_ref()
            .ok_or(SealError::Refused(not_observed()))?;
        let column =
            column(catalogue, target.table, target.column, codec).map_err(SealError::Refused)?;
        let suite = self
            .shared
            .registry
            .select(&self.shared.selected)
            .map_err(|error| SealError::Refused(failed(error.into())))?;
        let row = RowTarget {
            domain: &self.shared.content,
            space: &address,
            table_id: catalogue.table(target.table).map_err(SealError::Refused)?,
            row_id: &row_id,
        };
        let (writer, prefix) = begin_stream(
            &suite,
            &key,
            &row,
            &column,
            &mut **self.shared.random.borrow_mut(),
        )
        .map_err(|error| match error {
            ContentError::NotStreamable => refused("only unindexed bytes columns stream"),
            error => SealError::Refused(failed(error)),
        })?;
        Ok(Box::new(Sealer { writer, prefix }))
    }
}

/// The plans of every declared table.
pub(crate) fn plans(
    declarations: &E2eeDeclarations,
) -> Result<BTreeMap<String, TablePlan>, crate::error::ClientError> {
    use crate::error::ClientError;
    let mut plans = BTreeMap::new();
    for (table, entry) in &declarations.tables {
        if let Some(name) = entry
            .equality
            .iter()
            .find(|name| !entry.columns.contains_key(*name))
        {
            return Err(ClientError::Settings(format!(
                "table `{table}`: the equality index `{name}` is not an encrypted column"
            )));
        }
        let mut columns = BTreeMap::new();
        for (name, column) in &entry.columns {
            columns.insert(
                name.clone(),
                ColumnCodec::new(
                    name,
                    &column.plain,
                    column.cell_type(),
                    column.merge.as_ref(),
                    entry.equality.contains(name),
                )?,
            );
        }
        plans.insert(
            table.clone(),
            TablePlan {
                entry: entry.clone(),
                columns,
            },
        );
    }
    Ok(plans)
}
