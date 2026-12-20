//! Sealing and opening stored encrypted values (`E2EE_PROTOCOL.md` §4.1,
//! §4.2, §5.1, §5.2, §5.5), over the cell and stream
//! record formats of [`crate::records`].
//!
//! A write seals every supplied encrypted cell, and its equality token,
//! under one [`WriteKey`]: a held key is enough, nothing else is checked
//! (§5.1). A read opens a stored value with the held key of the epoch it
//! names, of any mark (only a key of the space's own root decides that a
//! value is invalid), and classifies everything it cannot return: the two
//! short values with fixed meanings, malformed and unauthentic records
//! (`invalid-ciphertext`), unrouted mechanisms (`unsupported-format`), and
//! versions the device does not hold ([`Opened::Missing`], which the
//! runtime acquires and settles with
//! [`HeldKeys::settle_missing`](super::held::HeldKeys::settle_missing)).
//! A cell sealed under another space this device holds is returned and
//! reported `stale-space`. A provider failure is always an error, never an
//! unreadable cell, and no other candidate key is tried after it.

use std::collections::BTreeMap;

use zeroize::Zeroizing;

use crate::agility::StreamWriter;
use crate::error::Error;
use crate::random::RandomSource;
use crate::records::{
    self, CELL_RECORD, EqualityValue, MIN_RECORD_PAYLOAD, RecordKind, StoredRecord,
    read_stored_record,
};
use crate::registry::{Registry, Suite};

use super::super::error::ProtocolError;
use super::super::records::space::SpaceAddress;
use super::held::{HeldKeys, HeldSpace, KeyMark, WriteKey};
use super::{ContentError, ContentResult, DataError, EncryptedColumn, RowTarget};

/// The length of the shortest stored cell record (header plus 47 payload
/// bytes). Any shorter non-empty stored value is `invalid-ciphertext` (§4.1).
pub fn min_cell_record_len() -> usize {
    CELL_RECORD
        .header()
        .expect("the cell record mechanism is valid")
        .len()
        + MIN_RECORD_PAYLOAD
}

/// One encrypted cell of a write: its column, Jazz's native encoding of
/// the value, and, for an equality-indexed column, the logical value its
/// token hashes. The value and the equality value are never printed.
#[derive(Clone, Copy)]
pub struct CellInput<'a> {
    pub column: EncryptedColumn<'a>,
    pub value: &'a [u8],
    pub equality: Option<&'a EqualityValue>,
}

impl core::fmt::Debug for CellInput<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("CellInput")
            .field("column", &self.column)
            .field("value", &"..")
            .field("equality", &self.equality.map(|_| ".."))
            .finish()
    }
}

/// A sealed cell: the stored cell record and, for an equality-indexed
/// column, the token for `__e2ee_eq_<column>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SealedCell {
    pub column_id: String,
    pub stored: Vec<u8>,
    pub equality_token: Option<Vec<u8>>,
}

/// A write's sealed cells, all under one version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SealedCells {
    pub epoch_id: String,
    pub cells: Vec<SealedCell>,
}

/// Seals one cell under `key` and computes its token with the same key and
/// version (§5.2).
pub(crate) fn seal_one(
    suite: &Suite<'_>,
    key: &[u8; 32],
    epoch_id: &str,
    row: &RowTarget<'_>,
    cell: &CellInput<'_>,
    rng: &mut dyn RandomSource,
) -> ContentResult<SealedCell> {
    let column = &cell.column;
    let stored = records::encrypt_cell_value(
        suite.cell,
        key,
        &row.cell(column.column_id, epoch_id),
        column.cell_type,
        cell.value,
        rng,
    )?;
    let equality_token = match (&column.equality, cell.equality) {
        (None, None) => None,
        (Some(index), Some(value)) => Some(records::equality_token_of(
            suite.equality,
            key,
            &row.equality(column.column_id, epoch_id),
            column.cell_type,
            index,
            value,
        )?),
        // An indexed column needs its value; a column without an index
        // takes none.
        _ => return Err(Error::InvalidInput.into()),
    };
    Ok(SealedCell {
        column_id: column.column_id.to_owned(),
        stored,
        equality_token,
    })
}

/// Seals the encrypted cells of one write under `key` (§5.1, §5.2, H2),
/// with each equality-indexed column's token under the same key and
/// version. A key of another space than the row's is
/// [`ProtocolError::InconsistentEvidence`]; a column given twice, or an
/// equality value missing for an indexed column or given for another, is
/// an invalid input. Any failure fails the whole write
/// (`encryption-failed`); plaintext is never returned.
pub fn seal_cells(
    suite: &Suite<'_>,
    key: &WriteKey<'_>,
    row: &RowTarget<'_>,
    cells: &[CellInput<'_>],
    rng: &mut dyn RandomSource,
) -> ContentResult<SealedCells> {
    if key.address() != row.space {
        return Err(ProtocolError::InconsistentEvidence.into());
    }
    let mut seen = std::collections::BTreeSet::new();
    if !cells.iter().all(|cell| seen.insert(cell.column.column_id)) {
        return Err(Error::InvalidInput.into());
    }
    let epoch_id = key.epoch_id();
    let sealed = cells
        .iter()
        .map(|cell| seal_one(suite, key.key(), epoch_id, row, cell, rng))
        .collect::<ContentResult<_>>()?;
    Ok(SealedCells {
        epoch_id: epoch_id.to_owned(),
        cells: sealed,
    })
}

/// What opening one stored value gives (§4.1–§4.3).
/// A decrypted value is never printed.
#[derive(Clone, PartialEq, Eq)]
pub enum Opened {
    /// Jazz's native encoding of the value, cleared on drop.
    Value(Zeroizing<Vec<u8>>),
    /// A value sealed under another space this device holds keys of: the
    /// row is returned and reported `stale-space`.
    StaleSpace {
        value: Zeroizing<Vec<u8>>,
        space: SpaceAddress,
    },
    /// The empty byte string, "never written": the column's declared
    /// default (or null for an optional column). Core reports `empty-cell`
    /// when the value is stored in the row rather than supplied by a lens.
    Empty,
    /// A version of the row's space this device does not hold: the runtime
    /// acquires it, at most once per read, and settles the report.
    Missing { epoch_id: String },
    /// Unreadable: `invalid-ciphertext`, `unsupported-format`.
    Unreadable(DataError),
}

impl core::fmt::Debug for Opened {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Value(_) => f.write_str("Value(..)"),
            Self::StaleSpace { space, .. } => f
                .debug_struct("StaleSpace")
                .field("value", &"..")
                .field("space", space)
                .finish(),
            Self::Empty => f.write_str("Empty"),
            Self::Missing { epoch_id } => f
                .debug_struct("Missing")
                .field("epoch_id", epoch_id)
                .finish(),
            Self::Unreadable(code) => f.debug_tuple("Unreadable").field(code).finish(),
        }
    }
}

impl Opened {
    /// The data error this outcome reports, if it is decided. A lens-
    /// supplied empty value is not reported; core tells the two apart.
    pub fn report(&self) -> Option<DataError> {
        match self {
            Self::StaleSpace { .. } => Some(DataError::StaleSpace),
            Self::Empty => Some(DataError::EmptyCell),
            Self::Unreadable(code) => Some(*code),
            Self::Value(_) | Self::Missing { .. } => None,
        }
    }

    /// A strict read (§4.4): a cell that leaves its row out fails the read.
    /// [`Opened::Missing`] stays, for the runtime to acquire and settle;
    /// a settled report fails the strict read too.
    pub fn strict(self) -> ContentResult<Self> {
        match self {
            Self::Unreadable(code) => Err(ContentError::Data(code)),
            other => Ok(other),
        }
    }
}

/// Maps a decryption error: authentication failures and unrouted
/// mechanisms are unreadable cells; anything else (a provider failure, an
/// invalid identity) is an error.
fn unreadable(error: Error) -> ContentResult<DataError> {
    match error {
        Error::InvalidCiphertext => Ok(DataError::InvalidCiphertext),
        Error::UnsupportedFormat => Ok(DataError::UnsupportedFormat),
        other => Err(other.into()),
    }
}

/// Decrypts a whole stored value, read as `record`, under `key` for `row`.
pub(crate) fn decrypt_with(
    registry: &Registry,
    key: &[u8; 32],
    row: &RowTarget<'_>,
    column: &EncryptedColumn<'_>,
    record: &StoredRecord<'_>,
) -> ContentResult<Result<Zeroizing<Vec<u8>>, DataError>> {
    let identity = row.cell(column.column_id, record.epoch_id);
    let result = match record.kind {
        RecordKind::Cell => {
            records::decrypt_cell_record(registry, key, &identity, column.cell_type, record)
        }
        RecordKind::Stream => {
            records::decrypt_stream_record(registry, key, &identity, column.cell_type, record)
        }
    };
    match result {
        Ok(value) => Ok(Ok(value)),
        Err(error) => Ok(Err(unreadable(error)?)),
    }
}

/// The value and the index of the candidate key that opened it, or why
/// none did.
type Attempt = Result<(Zeroizing<Vec<u8>>, usize), DataError>;

/// Tries each candidate key in turn: the first that authenticates wins; an
/// unrouted mechanism is the same for every key and ends the search.
/// `None` when there is no candidate.
fn try_keys<'k>(
    registry: &Registry,
    candidates: impl IntoIterator<Item = (&'k HeldSpace, &'k [u8; 32])>,
    row: &RowTarget<'_>,
    column: &EncryptedColumn<'_>,
    record: &StoredRecord<'_>,
) -> ContentResult<Option<Attempt>> {
    let mut outcome = None;
    for (index, (space, key)) in candidates.into_iter().enumerate() {
        let target = row.in_space(space.address());
        match decrypt_with(registry, key, &target, column, record)? {
            Ok(value) => return Ok(Some(Ok((value, index)))),
            Err(DataError::UnsupportedFormat) => {
                return Ok(Some(Err(DataError::UnsupportedFormat)));
            }
            Err(code) => outcome = Some(Err(code)),
        }
    }
    Ok(outcome)
}

/// Classifies a stored value before any key is used: `None` for a
/// record to decrypt.
pub(crate) fn classify_short(stored: &[u8]) -> Option<Opened> {
    if stored.is_empty() {
        return Some(Opened::Empty);
    }
    if stored.len() < min_cell_record_len() {
        return Some(Opened::Unreadable(DataError::InvalidCiphertext));
    }
    None
}

/// Opens a stored value of `column` in `row` with the held keys (§4.1,
/// §4.2): any held key of the epoch the record names decrypts, of any
/// mark, with no access check.
///
/// A stream record in a column that may not stream is
/// `unsupported-format` (large-value format). Only a key of the row's
/// space's own root decides that a value is invalid; a key of another root
/// of the address (such as this device's refused creation) only opens the
/// values sealed under it. When no such key of the epoch is held, the held
/// keys of other spaces are tried: a value that authenticates under one is
/// [`Opened::StaleSpace`]. Otherwise an epoch an acquisition showed is not
/// in the space's chain is `invalid-ciphertext`, and any other is
/// [`Opened::Missing`].
pub fn open_cell(
    registry: &Registry,
    held: &HeldKeys,
    row: &RowTarget<'_>,
    column: &EncryptedColumn<'_>,
    stored: &[u8],
) -> ContentResult<Opened> {
    open_cell_with(&mut KeyLookups::new(held), registry, row, column, stored)
}

/// The held keys of each epoch and address a read has looked up
/// ([`HeldKeys::keys_of`]), so that the cells of one read do not search the
/// held keys again for every cell. It borrows the held keys, which cannot
/// change while it lives, so a remembered lookup is what a new one would
/// return.
pub struct KeyLookups<'k> {
    held: &'k HeldKeys,
    found: BTreeMap<SpaceAddress, BTreeMap<String, Lookup<'k>>>,
}

/// What one address and epoch's lookup found.
struct Lookup<'k> {
    /// The held keys of the epoch, each with whether it decides a cell.
    own: Vec<(&'k HeldSpace, &'k [u8; 32], bool)>,
    /// Whether a root of the address holds the epoch's key marked refused.
    refused: bool,
}

impl<'k> KeyLookups<'k> {
    pub fn new(held: &'k HeldKeys) -> Self {
        Self {
            held,
            found: BTreeMap::new(),
        }
    }

    fn lookup(&mut self, address: &SpaceAddress, epoch_id: &str) -> &Lookup<'k> {
        let held = self.held;
        if !self
            .found
            .get(address)
            .is_some_and(|epochs| epochs.contains_key(epoch_id))
        {
            let lookup = Lookup {
                own: held.keys_of(address, epoch_id),
                refused: held.roots_of(address).into_iter().any(|space| {
                    space
                        .depth_of(epoch_id)
                        .is_some_and(|depth| space.mark(depth) == Some(&KeyMark::Refused))
                }),
            };
            self.found
                .entry(address.clone())
                .or_default()
                .insert(epoch_id.to_owned(), lookup);
        }
        &self.found[address][epoch_id]
    }

    /// Whether a root of `address` holds the key of `epoch_id` marked
    /// refused: a cell that opened under it is one this device sealed under
    /// a creation that lost.
    pub fn under_refused_key(&mut self, address: &SpaceAddress, epoch_id: &str) -> bool {
        self.lookup(address, epoch_id).refused
    }
}

/// [`open_cell`], with the held keys' lookups of earlier cells of the same
/// read.
pub fn open_cell_with(
    lookups: &mut KeyLookups<'_>,
    registry: &Registry,
    row: &RowTarget<'_>,
    column: &EncryptedColumn<'_>,
    stored: &[u8],
) -> ContentResult<Opened> {
    if let Some(opened) = classify_short(stored) {
        return Ok(opened);
    }
    let record = match read_stored_record(stored) {
        Ok(record) => record,
        Err(error) => return Ok(Opened::Unreadable(unreadable(error)?)),
    };
    if record.kind == RecordKind::Stream && !column.may_stream() {
        return Ok(Opened::Unreadable(DataError::UnsupportedFormat));
    }
    let held = lookups.held;
    let epoch_id = record.epoch_id;
    let own = &lookups.lookup(row.space, epoch_id).own;
    let candidates = own.iter().map(|(space, key, _)| (*space, *key));
    match try_keys(registry, candidates, row, column, &record)? {
        Some(Ok((value, _))) => return Ok(Opened::Value(value)),
        Some(Err(code))
            if code == DataError::UnsupportedFormat || own.iter().any(|(_, _, own)| *own) =>
        {
            return Ok(Opened::Unreadable(code));
        }
        // Only keys of another root of the address, which do not open the
        // cell: they decide nothing, and the root's own key is missing.
        Some(Err(_)) | None => {}
    }
    let elsewhere = held.keys_elsewhere(row.space, epoch_id);
    if let Some(opened) = try_keys(registry, elsewhere.iter().copied(), row, column, &record)? {
        match opened {
            Ok((value, index)) => {
                let space = elsewhere[index].0.address().clone();
                return Ok(Opened::StaleSpace { value, space });
            }
            Err(DataError::UnsupportedFormat) => {
                return Ok(Opened::Unreadable(DataError::UnsupportedFormat));
            }
            // Another space's key that does not authenticate says nothing
            // about the row's own space: fall through.
            Err(_) => {}
        }
    }
    let absent = held
        .known(row.space)
        .is_some_and(|known| known.is_absent(epoch_id));
    Ok(if absent {
        Opened::Unreadable(DataError::InvalidCiphertext)
    } else {
        Opened::Missing {
            epoch_id: epoch_id.to_owned(),
        }
    })
}

/// Starts streaming one large value of `column` under `key` (§5.5, H5):
/// write the returned prefix (the routing record, then the stream header),
/// then the writer's output. Only non-indexed `bytes` columns stream
/// ([`ContentError::NotStreamable`]); the target is checked and the
/// metadata encrypted before any source byte is pulled.
pub fn begin_stream(
    suite: &Suite<'_>,
    key: &WriteKey<'_>,
    row: &RowTarget<'_>,
    column: &EncryptedColumn<'_>,
    rng: &mut dyn RandomSource,
) -> ContentResult<(Box<dyn StreamWriter>, Vec<u8>)> {
    if !column.may_stream() {
        return Err(ContentError::NotStreamable);
    }
    if key.address() != row.space {
        return Err(ProtocolError::InconsistentEvidence.into());
    }
    let epoch_id = key.epoch_id();
    Ok(records::begin_stream_value(
        suite.stream,
        key.key(),
        &row.cell(column.column_id, epoch_id),
        column.cell_type,
        rng,
    )?)
}
