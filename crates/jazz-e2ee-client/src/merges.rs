//! Encrypted text cells' effective values (`E2EE_PROTOCOL.md` §5.7, core
//! hooks H12): what a read shows for a cell whose origin is a mark.
//!
//! Core gathers, for each such cell, the mark's resolution and its inputs
//! as stored ([`MergeMark`]); here they are opened under the held keys and
//! merged with the column's pinned `MERGE_FN`, exactly as plaintext Core
//! merges (SPEC 4 §4.3):
//!
//! ```text
//!   resolution `merged` ──► its value (checked against the derivation when asked)
//!   resolution `unreadable` ──► `sent` as stored (reads invalid-ciphertext)
//!   pending ──► merge(base, held, c1) ─► merge(c1, m1, c2) … ─► merge(cn, mn, sent)
//! ```
//!
//! Inputs that do not open are handled by the protocol's rules: an
//! unreadable `held` or `base` is absent; an unreadable `sent` gives no
//! value (the row reads `invalid-ciphertext`); a missing key, an unknown
//! version or envelope never counts as unreadable and leaves the cell
//! unreadable for that reason (`key-pending`, `key-unavailable`,
//! `unsupported-format`), as the cell itself would.
//!
//! Derived plaintexts are cached in memory only (private local state,
//! never the shared store), per mark: a mark's inputs never change.

use std::collections::{BTreeMap, VecDeque};

use jazz::db::MergeAnnotation;
use jazz::e2ee::{MergeDerivation, MergeInput, MergeInputs, MergeMark, MergeResolution};
use jazz::ids::RowUuid;
use jazz::records::Value;
use jazz_e2ee::Zeroizing;
use jazz_e2ee::protocol::content::HeldKeys;
use jazz_e2ee::protocol::content::cells::{Opened, open_cell};
use jazz_e2ee::protocol::content::{ContentError, DataError, EncryptedColumn, RowTarget};
use jazz_e2ee::registry::Registry;

use crate::values::ColumnCodec;

/// How many derived plaintexts a client keeps: the oldest goes first.
pub(crate) const DERIVED_ENTRIES: usize = 16_384;

/// How many received annotations wait for the runtime to keep them, at
/// most: past it the oldest are dropped (a restart then asks for them).
pub(crate) const UNSAVED_ANNOTATIONS: usize = 262_144;

/// A mark, as the cache keys it: (table, row, column, branch key, seq).
pub(crate) type MarkKey = (String, RowUuid, String, Vec<u8>, u64);

/// The client's encrypted text merge state.
pub(crate) struct MergeState {
    /// Derived effective values by mark: `None` is a null value.
    derived: BTreeMap<MarkKey, Option<Zeroizing<String>>>,
    order: VecDeque<MarkKey>,
    /// The merge budget (`MERGE_WORK_BUDGET`; tests match Core's).
    pub(crate) budget: u64,
    /// Whether a stored resolution is checked against the derivation
    /// (`merge-mismatch`): off in apps by default, on in tests.
    pub(crate) check: bool,
    /// Marks already reported `merge-fallback` or `merge-mismatch`.
    reported: std::collections::BTreeSet<(MarkKey, bool)>,
    /// Marks whose stored `merged` resolution did not open here: Core
    /// gathers (and fetches) their inputs as for a pending mark
    /// (`E2eeHooks::merge_resolution_unopened`).
    unopened: std::collections::BTreeSet<MarkKey>,
    /// Marks noted in `unopened` since Core last took them: their inputs
    /// are to be fetched (`E2eeHooks::take_unopened_merges`).
    pub(crate) newly_unopened: Vec<MarkKey>,
    /// Annotations received and not yet kept in the private store.
    pub(crate) unsaved: VecDeque<MergeAnnotation>,
    /// How many annotations were ever noted in `unsaved`: the one at its
    /// front is number `noted - unsaved.len()`, so a save removes exactly
    /// what it saved, whatever arrived or was dropped meanwhile.
    noted: u64,
    /// Annotations the private store held at open, for the database.
    pub(crate) restored: Vec<MergeAnnotation>,
    /// Which derived marks this client saves, and when
    /// ([`crate::resolve`]).
    pub(crate) resolver: crate::resolve::Resolver,
    /// The tokens of the values merged lately: a mark chain merges each
    /// step over the one before it, so each value is a few edits from one
    /// already cut ([`jazz_text::merge_with`]). Only speeds merges up;
    /// never changes one. Holds plaintext, wiped when dropped or cleared.
    tokens: jazz_text::TokenCache,
}

impl Default for MergeState {
    fn default() -> Self {
        Self {
            derived: BTreeMap::new(),
            order: VecDeque::new(),
            budget: jazz_text::MERGE_WORK_BUDGET,
            check: cfg!(any(test, feature = "testing")),
            reported: Default::default(),
            unopened: Default::default(),
            newly_unopened: Vec::new(),
            unsaved: VecDeque::new(),
            noted: 0,
            restored: Vec::new(),
            resolver: Default::default(),
            tokens: jazz_text::TokenCache::new(),
        }
    }
}

impl MergeState {
    /// Whether the value of mark `key` is cached.
    pub(crate) fn holds(&self, key: &MarkKey) -> bool {
        self.derived.contains_key(key)
    }

    fn cached(&self, key: &MarkKey) -> Option<Option<String>> {
        self.derived
            .get(key)
            .map(|value| value.as_ref().map(|text| text.to_string()))
    }

    fn cache(&mut self, key: MarkKey, value: Option<String>) {
        if self
            .derived
            .insert(key.clone(), value.map(Zeroizing::new))
            .is_none()
        {
            self.order.push_back(key);
            while self.order.len() > DERIVED_ENTRIES {
                if let Some(old) = self.order.pop_front() {
                    self.derived.remove(&old);
                }
            }
        }
    }

    /// Whether the stored resolution of mark `key` did not open here.
    pub(crate) fn unopened(&self, key: &MarkKey) -> bool {
        self.unopened.contains(key)
    }

    /// Note that the stored resolution of mark `key` did not open: whether
    /// for the first time (it is then reported).
    fn note_unopened(&mut self, key: &MarkKey) -> bool {
        if self.unopened.len() >= DERIVED_ENTRIES && !self.unopened.contains(key) {
            self.unopened.clear();
        }
        let first = self.unopened.insert(key.clone());
        if first && self.newly_unopened.len() < DERIVED_ENTRIES {
            self.newly_unopened.push(key.clone());
        }
        first
    }

    /// Whether a mark's fallback (`false`) or mismatch (`true`) is told
    /// for the first time.
    pub(crate) fn first_report(&mut self, mark: &MarkKey, mismatch: bool) -> bool {
        if self.reported.len() >= DERIVED_ENTRIES {
            self.reported.clear();
        }
        self.reported.insert((mark.clone(), mismatch))
    }

    /// Forget every derived plaintext (sign-out, a closed runtime), and
    /// what the resolver knew.
    pub(crate) fn clear(&mut self) {
        self.derived.clear();
        self.order.clear();
        self.unopened.clear();
        self.newly_unopened.clear();
        self.resolver.clear();
        self.tokens.clear();
    }

    /// Forget the derived value of one mark: its inputs are fetched and
    /// derived again (a resolution refused `stale-inputs`).
    pub(crate) fn forget(&mut self, key: &MarkKey) {
        if self.derived.remove(key).is_some() {
            self.order.retain(|kept| kept != key);
        }
    }

    /// The annotations to keep, and how far they go (for [`Self::saved`]).
    pub(crate) fn to_save(&self) -> (Vec<MergeAnnotation>, u64) {
        (self.unsaved.iter().cloned().collect(), self.noted)
    }

    /// The annotations up to `through` ([`Self::to_save`]) are kept: no
    /// longer unsaved. Those noted since stay.
    pub(crate) fn saved(&mut self, through: u64) {
        let mut front = self.noted - self.unsaved.len() as u64;
        while front < through && self.unsaved.pop_front().is_some() {
            front += 1;
        }
    }

    /// Note annotations to keep, bounded.
    pub(crate) fn note_received(&mut self, merges: &[MergeAnnotation]) {
        for merge in merges {
            self.unsaved.push_back(merge.clone());
            self.noted += 1;
            while self.unsaved.len() > UNSAVED_ANNOTATIONS {
                self.unsaved.pop_front();
            }
        }
    }
}

/// What a cell's effective value comes to.
#[derive(Debug)]
pub(crate) enum Effective {
    /// The value: `None` is null.
    Value(Option<String>),
    /// No value: the cell reads as `opened` would (a stored value that does
    /// not decrypt, a key not held, an unknown format).
    Unopened(Opened),
    /// A mark the store did not gather, as this client said it held its
    /// value, is no longer cached: the row is `merge-pending` until it is
    /// read again.
    Pending,
}

/// One input as opened: a value, absent (it did not decrypt: an
/// unreadable input), or blocked on something that is not "unreadable".
pub(crate) enum Input {
    Value(Option<String>),
    Unreadable,
    Blocked(Opened),
    /// See [`Effective::Pending`].
    Pending,
}

/// Something worth telling the app, found while deriving.
pub(crate) enum Notice {
    /// An input of the mark at (key, seq) did not decrypt and was treated
    /// as absent (`invalid-ciphertext` against that input).
    UnreadableInput,
    /// A merge past the budget: the write stands as sent.
    Fallback(MarkKey),
    /// A stored resolution differs from the derivation.
    Mismatch(MarkKey),
    /// A stored `merged` resolution did not open under the held keys: the
    /// mark is derived from its inputs instead, never taken as unreadable.
    ResolutionUnreadable,
}

/// Derives effective values for one cell's marks.
pub(crate) struct Deriver<'a> {
    pub(crate) registry: &'a Registry,
    pub(crate) held: &'a HeldKeys,
    pub(crate) target: &'a RowTarget<'a>,
    pub(crate) column: &'a EncryptedColumn<'a>,
    pub(crate) codec: &'a ColumnCodec,
    pub(crate) table: &'a str,
    pub(crate) row: RowUuid,
    pub(crate) name: &'a str,
    pub(crate) state: &'a std::cell::RefCell<MergeState>,
    pub(crate) notices: Vec<Notice>,
    /// The values of the derivation's marks evaluated so far, in order.
    pub(crate) done: Vec<Input>,
    /// The derivation's marks without a resolution whose value (or
    /// unreadable `sent`) this client established, with their mark rows:
    /// what a resolver may save ([`crate::resolve`]).
    pub(crate) unresolved: Vec<(MarkKey, jazz::e2ee::MergeMarkRow, crate::resolve::Outcome)>,
    /// The derivation's marks that have a resolution.
    pub(crate) resolved: Vec<MarkKey>,
}

impl Deriver<'_> {
    /// The effective value of a cell, its derivation's marks evaluated in
    /// order (each after the marks it names): the last is the cell's.
    pub(crate) fn effective(
        &mut self,
        derivation: &MergeDerivation,
    ) -> Result<Effective, ContentError> {
        self.done.clear();
        for mark in &derivation.marks {
            let value = self.mark(mark)?;
            let key = self.key(mark);
            match (&mark.resolution, &mark.row, &value) {
                (Some(_), _, _) => self.resolved.push(key),
                (None, Some(row), Input::Value(value)) => self.unresolved.push((
                    key,
                    row.clone(),
                    crate::resolve::Outcome::Merged(value.clone().map(Zeroizing::new)),
                )),
                // Only `sent` makes a mark's value unreadable (a `held` or
                // `base` that does not open is absent): `unreadable`.
                (None, Some(row), Input::Unreadable) => {
                    self.unresolved
                        .push((key, row.clone(), crate::resolve::Outcome::Unreadable))
                }
                // A key, a format or an input not held: no resolution,
                // the mark stays pending.
                _ => {}
            }
            self.done.push(value);
        }
        Ok(match self.done.pop() {
            Some(Input::Value(value)) => Effective::Value(value),
            Some(Input::Unreadable) | None => {
                Effective::Unopened(Opened::Unreadable(DataError::InvalidCiphertext))
            }
            Some(Input::Blocked(opened)) => Effective::Unopened(opened),
            Some(Input::Pending) => Effective::Pending,
        })
    }

    fn key(&self, mark: &MergeMark) -> MarkKey {
        (
            self.table.to_owned(),
            self.row,
            self.name.to_owned(),
            mark.key.clone(),
            mark.at,
        )
    }

    fn mark(&mut self, mark: &MergeMark) -> Result<Input, ContentError> {
        let key = self.key(mark);
        let check = self.state.borrow().check;
        match &mark.resolution {
            Some(MergeResolution::Merged(stored)) => {
                let resolved = self.open(Some(stored))?;
                match resolved {
                    Input::Value(value) => {
                        let derived = match &mark.inputs {
                            Some(inputs) if check => match self.derive(&key, inputs)? {
                                Input::Value(derived) => Some(derived),
                                _ => None,
                            },
                            Some(_) => None,
                            None => self.state.borrow().cached(&key),
                        };
                        if check && derived.as_ref().is_some_and(|derived| *derived != value) {
                            self.notices.push(Notice::Mismatch(key));
                        }
                        Ok(Input::Value(value))
                    }
                    // A merged value that does not decrypt is reported, and
                    // the value is derived from the inputs instead (protocol
                    // §5.7). It never makes the mark unreadable: only an
                    // unreadable `sent` does, found by the derivation. With
                    // the inputs not held (a resolved mark's are not
                    // gathered until the hooks say it did not open), the
                    // value is not established yet: `merge-pending`, never
                    // a later mark's absent input.
                    Input::Unreadable => {
                        if self.state.borrow_mut().note_unopened(&key) {
                            self.notices.push(Notice::ResolutionUnreadable);
                        }
                        match &mark.inputs {
                            Some(inputs) => self.derived(&key, inputs),
                            None => Ok(match self.state.borrow().cached(&key) {
                                Some(value) => Input::Value(value),
                                None => Input::Pending,
                            }),
                        }
                    }
                    blocked => Ok(blocked),
                }
            }
            // `sent` did not decrypt: the stored bytes stand.
            Some(MergeResolution::Unreadable) => match &mark.inputs {
                Some(inputs) => {
                    let sent = self.input(&inputs.sent)?;
                    if check && matches!(sent, Input::Value(_)) {
                        self.notices.push(Notice::Mismatch(key));
                    }
                    Ok(sent)
                }
                None => Ok(Input::Unreadable),
            },
            None => {
                let derived = match &mark.inputs {
                    Some(inputs) => self.derived(&key, inputs)?,
                    // Core gathered nothing below a mark this client said
                    // it holds the value of.
                    None => match self.state.borrow().cached(&key) {
                        Some(value) => Input::Value(value),
                        None => Input::Pending,
                    },
                };
                // A read at a cut (a serializable transaction's snapshot)
                // that cannot derive the mark (an input not held, or one
                // this client lacks the key or format for) takes the
                // resolution stored after the cut: a mark at or before the
                // cut has one effective value whenever its resolution
                // arrives (protocol §5.7 "Branches"). One that derives
                // keeps its snapshot's value. They differ only for a wrong
                // resolution (`merge-mismatch`), whose treatment follows
                // the stored-resolution-wins decision (§5.7).
                match (&mark.after_cut, derived) {
                    (Some(later), derived @ (Input::Pending | Input::Blocked(_))) => {
                        Ok(match self.stored_resolution(later)? {
                            Input::Value(value) => Input::Value(value),
                            Input::Unreadable if matches!(later, MergeResolution::Unreadable) => {
                                Input::Unreadable
                            }
                            // A `merged` value that does not decrypt: never
                            // the value, never unreadable. Its inputs are
                            // fetched, as for a resolution at the cut.
                            Input::Unreadable => {
                                if self.state.borrow_mut().note_unopened(&key) {
                                    self.notices.push(Notice::ResolutionUnreadable);
                                }
                                derived
                            }
                            // It does not open here either.
                            _ => derived,
                        })
                    }
                    (_, derived) => Ok(derived),
                }
            }
        }
    }

    /// What a stored resolution gives, opened, without checking it against
    /// a derivation.
    fn stored_resolution(&self, resolution: &MergeResolution) -> Result<Input, ContentError> {
        match resolution {
            MergeResolution::Merged(stored) => self.open(Some(stored)),
            // `sent` did not decrypt: the stored bytes stand.
            MergeResolution::Unreadable => Ok(Input::Unreadable),
        }
    }

    /// [`Self::derive`], through the cache.
    fn derived(&mut self, key: &MarkKey, inputs: &MergeInputs) -> Result<Input, ContentError> {
        if let Some(value) = self.state.borrow().cached(key) {
            return Ok(Input::Value(value));
        }
        let derived = self.derive(key, inputs)?;
        if let Input::Value(value) = &derived {
            self.state.borrow_mut().cache(key.clone(), value.clone());
        }
        Ok(derived)
    }

    /// `merge(base, held, sent)`, folded over the chain as plaintext Core
    /// folds a commit's writes of one cell (protocol §5.7, "Chain").
    fn derive(&mut self, key: &MarkKey, inputs: &MergeInputs) -> Result<Input, ContentError> {
        let base = self.input(&inputs.base)?;
        let held = self.input(&inputs.held)?;
        let sent = self.input(&inputs.sent)?;
        let mut chain = Vec::with_capacity(inputs.chain.len());
        for value in &inputs.chain {
            chain.push(self.open(Some(value))?);
        }
        let mut chain = chain.into_iter();
        let Some(first) = chain.next() else {
            return Ok(self.merge(key, &base, &held, sent));
        };
        let mut previous = first.clone_input();
        let mut merged = self.merge(key, &base, &held, first);
        for next in chain {
            let following = next.clone_input();
            merged = self.merge(key, &previous, &merged, next);
            previous = following;
        }
        Ok(self.merge(key, &previous, &merged, sent))
    }

    /// Plaintext Core's merge rule over opened inputs (SPEC 4 §4.3,
    /// `INV-HIST-24`).
    fn merge(&mut self, key: &MarkKey, base: &Input, held: &Input, sent: Input) -> Input {
        // In plaintext Core's order: a null `sent` or `held` decides
        // without reading `base`, so a missing key there changes nothing.
        let sent_text = match sent {
            Input::Value(Some(text)) => text,
            // A null write, or one that does not decrypt (or is not
            // established yet), stands as sent.
            other => return other,
        };
        let held = match held {
            Input::Value(Some(text)) => text,
            Input::Value(None) => return Input::Value(Some(sent_text)),
            Input::Unreadable => {
                self.notices.push(Notice::UnreadableInput);
                return Input::Value(Some(sent_text));
            }
            // A key or a format not held leaves the mark pending.
            Input::Blocked(opened) => return Input::Blocked(clone_opened(opened)),
            Input::Pending => return Input::Pending,
        };
        let base = match base {
            Input::Value(Some(text)) => text.as_str(),
            Input::Value(None) if self.codec.nullable => "",
            Input::Value(None) => return Input::Value(Some(sent_text)),
            Input::Unreadable => {
                self.notices.push(Notice::UnreadableInput);
                ""
            }
            Input::Blocked(opened) => return Input::Blocked(clone_opened(opened)),
            Input::Pending => return Input::Pending,
        };
        let Some((function, format)) = self.codec.merge else {
            return Input::Value(Some(sent_text));
        };
        let merged = {
            let mut state = self.state.borrow_mut();
            let budget = state.budget;
            jazz_text::merge_with(
                function,
                format,
                base,
                held,
                &sent_text,
                budget,
                &mut state.tokens,
            )
        };
        match merged {
            Ok(Some(merged)) => Input::Value(Some(merged)),
            Ok(None) => {
                self.notices.push(Notice::Fallback(key.clone()));
                Input::Value(Some(sent_text))
            }
            Err(_) => Input::Blocked(Opened::Unreadable(DataError::UnsupportedFormat)),
        }
    }

    fn input(&mut self, input: &MergeInput) -> Result<Input, ContentError> {
        match input {
            MergeInput::Stored(bytes) => self.open(bytes.as_ref()),
            MergeInput::Mark(index) => Ok(self
                .done
                .get(*index)
                .map(Input::clone_input)
                .unwrap_or(Input::Pending)),
        }
    }

    /// One stored input, opened and read as text of the column's type.
    fn open(&self, stored: Option<&Vec<u8>>) -> Result<Input, ContentError> {
        let opened = match stored {
            None => Opened::Empty,
            Some(bytes) => open_cell(self.registry, self.held, self.target, self.column, bytes)?,
        };
        Ok(match opened {
            Opened::Value(plaintext)
            | Opened::StaleSpace {
                value: plaintext, ..
            } => self.text(self.codec.decode(&plaintext)),
            Opened::Empty => self.text(self.codec.empty.clone()),
            Opened::Unreadable(DataError::InvalidCiphertext | DataError::EncryptionFailed) => {
                Input::Unreadable
            }
            other => Input::Blocked(other),
        })
    }

    /// A decoded value as text: anything but a string (or null, on an
    /// optional column) of the column's type is unreadable.
    fn text(&self, value: Option<Value>) -> Input {
        match value {
            Some(Value::String(text)) => Input::Value(Some(text)),
            Some(Value::Nullable(None)) => Input::Value(None),
            Some(Value::Nullable(Some(inner))) => match *inner {
                Value::String(text) => Input::Value(Some(text)),
                _ => Input::Unreadable,
            },
            _ => Input::Unreadable,
        }
    }
}

impl Input {
    fn clone_input(&self) -> Input {
        match self {
            Input::Value(value) => Input::Value(value.clone()),
            Input::Unreadable => Input::Unreadable,
            Input::Blocked(opened) => Input::Blocked(clone_opened(opened)),
            Input::Pending => Input::Pending,
        }
    }
}

fn clone_opened(opened: &Opened) -> Opened {
    match opened {
        Opened::Value(value) => Opened::Value(value.clone()),
        Opened::StaleSpace { value, space } => Opened::StaleSpace {
            value: value.clone(),
            space: space.clone(),
        },
        Opened::Empty => Opened::Empty,
        Opened::Missing { epoch_id } => Opened::Missing {
            epoch_id: epoch_id.clone(),
        },
        Opened::Unreadable(error) => Opened::Unreadable(*error),
    }
}

/// The private-store document received merge annotations are kept in
/// (protocol §5.7, §6.1): protected at rest like the device's secrets.
pub(crate) const ANNOTATIONS_DOCUMENT: &str = "merge-annotations";

/// How many annotations the document keeps: the newest win. A cell whose
/// annotation was dropped is asked for again when a read needs it.
pub(crate) const KEPT_ANNOTATIONS: usize = 65_536;

/// The document's encoding, `jazz-e2ee-merge-annotations-v1`: the magic
/// `JE2A` and version `01`, a four-byte count, then each annotation:
/// table, id (16 bytes), branch key, image seq, column, origin. Strings and
/// byte strings carry a four-byte length; integers are unsigned big-endian.
/// An origin is a tag, `00` unmarked, `01` stored, `02` pending, `03`
/// resolved, `04` unknown, followed for `01`–`03` by its branch key and
/// seq.
const ANNOTATIONS_MAGIC: [u8; 5] = [0x4a, 0x45, 0x32, 0x41, 0x01];

pub(crate) fn encode_annotations(merges: &[MergeAnnotation]) -> Vec<u8> {
    use jazz::db::CellOrigin;
    fn bytes(out: &mut Vec<u8>, value: &[u8]) {
        out.extend_from_slice(&(value.len() as u32).to_be_bytes());
        out.extend_from_slice(value);
    }
    let mut out = ANNOTATIONS_MAGIC.to_vec();
    out.extend_from_slice(&(merges.len() as u32).to_be_bytes());
    for merge in merges {
        bytes(&mut out, merge.table.as_bytes());
        out.extend_from_slice(&merge.id);
        bytes(&mut out, &merge.key);
        out.extend_from_slice(&merge.at.to_be_bytes());
        bytes(&mut out, merge.column.as_bytes());
        let (tag, at) = match &merge.origin {
            CellOrigin::Unmarked => (0u8, None),
            CellOrigin::Stored(key, seq) => (1, Some((key, *seq))),
            CellOrigin::Pending(key, seq) => (2, Some((key, *seq))),
            CellOrigin::Resolved(key, seq) => (3, Some((key, *seq))),
            CellOrigin::Unknown => (4, None),
        };
        out.push(tag);
        if let Some((key, seq)) = at {
            bytes(&mut out, key);
            out.extend_from_slice(&seq.to_be_bytes());
        }
    }
    out
}

/// The annotations a document holds; `None` when it is not this encoding.
pub(crate) fn decode_annotations(mut input: &[u8]) -> Option<Vec<MergeAnnotation>> {
    use jazz::db::CellOrigin;
    fn take<'a>(input: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
        let (head, rest) = input.split_at_checked(n)?;
        *input = rest;
        Some(head)
    }
    fn u32_(input: &mut &[u8]) -> Option<u32> {
        Some(u32::from_be_bytes(take(input, 4)?.try_into().ok()?))
    }
    fn u64_(input: &mut &[u8]) -> Option<u64> {
        Some(u64::from_be_bytes(take(input, 8)?.try_into().ok()?))
    }
    fn bytes(input: &mut &[u8]) -> Option<Vec<u8>> {
        let n = u32_(input)? as usize;
        Some(take(input, n)?.to_vec())
    }
    if take(&mut input, 5)? != ANNOTATIONS_MAGIC {
        return None;
    }
    let count = u32_(&mut input)? as usize;
    let mut out = Vec::with_capacity(count.min(KEPT_ANNOTATIONS));
    for _ in 0..count {
        let table = String::from_utf8(bytes(&mut input)?).ok()?;
        let id: [u8; 16] = take(&mut input, 16)?.try_into().ok()?;
        let key = bytes(&mut input)?;
        let at = u64_(&mut input)?;
        let column = String::from_utf8(bytes(&mut input)?).ok()?;
        let tag = take(&mut input, 1)?[0];
        let mut origin_at =
            || -> Option<(Vec<u8>, u64)> { Some((bytes(&mut input)?, u64_(&mut input)?)) };
        let origin = match tag {
            0 => CellOrigin::Unmarked,
            1 => {
                let (key, seq) = origin_at()?;
                CellOrigin::Stored(key, seq)
            }
            2 => {
                let (key, seq) = origin_at()?;
                CellOrigin::Pending(key, seq)
            }
            3 => {
                let (key, seq) = origin_at()?;
                CellOrigin::Resolved(key, seq)
            }
            4 => CellOrigin::Unknown,
            _ => return None,
        };
        out.push(MergeAnnotation {
            table,
            id,
            key,
            at,
            column,
            origin,
        });
    }
    input.is_empty().then_some(out)
}

/// `kept` with `new` over it, newest last, an annotation per cell and
/// image, at most [`KEPT_ANNOTATIONS`]: the oldest go first. An `Unknown`
/// origin is never kept: it says only that a relay could not tell.
pub(crate) fn merge_annotations(
    kept: Vec<MergeAnnotation>,
    new: impl IntoIterator<Item = MergeAnnotation>,
) -> Vec<MergeAnnotation> {
    type Key = (String, [u8; 16], Vec<u8>, u64, String);
    let mut by_key: BTreeMap<Key, (usize, MergeAnnotation)> = BTreeMap::new();
    for (n, merge) in kept.into_iter().chain(new).enumerate() {
        if merge.origin == jazz::db::CellOrigin::Unknown {
            continue;
        }
        let key = (
            merge.table.clone(),
            merge.id,
            merge.key.clone(),
            merge.at,
            merge.column.clone(),
        );
        by_key.insert(key, (n, merge));
    }
    let mut all: Vec<(usize, MergeAnnotation)> = by_key.into_values().collect();
    all.sort_by_key(|(n, _)| *n);
    let skip = all.len().saturating_sub(KEPT_ANNOTATIONS);
    all.into_iter().skip(skip).map(|(_, merge)| merge).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use jazz::db::CellOrigin;

    /// Contract: a save removes exactly the annotations it saved: those
    /// noted while it ran stay unsaved, and a save that never finishes
    /// (dropped) removes nothing.
    #[test]
    fn a_save_removes_only_what_it_saved() {
        let at = |at: u64| MergeAnnotation {
            table: "docs".to_owned(),
            id: [0xd0; 16],
            key: Vec::new(),
            at,
            column: "body".to_owned(),
            origin: CellOrigin::Unmarked,
        };
        let mut state = MergeState::default();
        state.note_received(&[at(1), at(2)]);
        let (batch, through) = state.to_save();
        assert_eq!(batch.len(), 2);
        // Arrived while the save ran.
        state.note_received(&[at(3)]);
        state.saved(through);
        assert_eq!(state.unsaved.iter().map(|a| a.at).collect::<Vec<_>>(), [3]);
        // A save dropped part-way: nothing removed, the next saves all.
        let (_, _dropped) = state.to_save();
        state.note_received(&[at(4)]);
        let (batch, through) = state.to_save();
        assert_eq!(batch.iter().map(|a| a.at).collect::<Vec<_>>(), [3, 4]);
        state.saved(through);
        assert!(state.unsaved.is_empty());
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn annotation(origin: CellOrigin) -> MergeAnnotation {
        MergeAnnotation {
            table: "docs".to_owned(),
            id: [0xd0; 16],
            key: vec![0x01, 0x02],
            at: 7,
            column: "body".to_owned(),
            origin,
        }
    }

    /// The `jazz-e2ee-merge-annotations-v1` document, byte for byte: a
    /// change to any of these bytes is a new encoding (a new name), never
    /// an edit of this one.
    #[test]
    fn the_annotations_document_has_its_pinned_encoding() {
        let merges = [
            annotation(CellOrigin::Unmarked),
            annotation(CellOrigin::Stored(vec![], 5)),
            annotation(CellOrigin::Pending(vec![0x01, 0x02], 6)),
            annotation(CellOrigin::Resolved(vec![0xaa], 0x0102_0304_0506_0708)),
        ];
        let encoded = encode_annotations(&merges);
        let entry = |tail: &str| {
            format!(
                "{table}{id}{key}{at}{column}{tail}",
                table = "00000004646f6373",
                id = "d0".repeat(16),
                key = "000000020102",
                at = "0000000000000007",
                column = "00000004626f6479",
            )
        };
        let expected = [
            "4a45324101".to_owned(),
            "00000004".to_owned(),
            entry("00"),
            entry("01000000000000000000000005"),
            entry("020000000201020000000000000006"),
            entry("0300000001aa0102030405060708"),
        ]
        .concat();
        assert_eq!(hex(&encoded), expected);
        assert_eq!(decode_annotations(&encoded).unwrap(), merges.to_vec());
    }

    /// Anything else is not this document: another magic or version,
    /// trailing bytes, an unknown origin tag, a short read.
    #[test]
    fn only_the_exact_encoding_decodes() {
        let encoded = encode_annotations(&[annotation(CellOrigin::Pending(vec![], 1))]);
        assert!(decode_annotations(&encoded).is_some());
        let mut other_version = encoded.clone();
        other_version[4] = 2;
        assert!(decode_annotations(&other_version).is_none());
        let mut trailing = encoded.clone();
        trailing.push(0);
        assert!(decode_annotations(&trailing).is_none());
        assert!(decode_annotations(&encoded[..encoded.len() - 1]).is_none());
        let mut tag = encoded.clone();
        // magic, count, table, id, key (2 bytes), image seq, column.
        let at = 5 + 4 + 8 + 16 + 6 + 8 + 8;
        tag[at] = 9;
        assert!(decode_annotations(&tag).is_none());
    }

    /// The newest annotation of a cell and image wins, `Unknown` is never
    /// kept, and the oldest go past the limit.
    #[test]
    fn kept_annotations_merge_newest_first_and_are_bounded() {
        let kept = vec![annotation(CellOrigin::Pending(vec![], 1))];
        let merged = merge_annotations(
            kept,
            [
                annotation(CellOrigin::Resolved(vec![], 1)),
                annotation(CellOrigin::Unknown),
            ],
        );
        assert_eq!(merged, vec![annotation(CellOrigin::Resolved(vec![], 1))]);
        let many = (0..KEPT_ANNOTATIONS as u64 + 3).map(|at| MergeAnnotation {
            at,
            ..annotation(CellOrigin::Unmarked)
        });
        let merged = merge_annotations(Vec::new(), many);
        assert_eq!(merged.len(), KEPT_ANNOTATIONS);
        assert_eq!(merged[0].at, 3);
    }
}
