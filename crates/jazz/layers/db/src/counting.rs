//! Which reading of a number a store wrote or sent under: what an update of
//! a counter needs to be read as its writer meant it (see
//! [`Counting`](crate::values::Counting)).
//!
//! Two records. An older build reads neither: it leaves them as they are and
//! reads and writes the store as before
//! ([`crate::format::STORAGE_FORMAT`] is unchanged). Neither is written on
//! open, only with the first write that needs it.
//!
//! Encoding `counter_totals.v1` (an authority): the table
//! `_jazz_counter_totals_v1 (first INTEGER PRIMARY KEY, last INTEGER NOT
//! NULL)`, seq ranges. Builds before jazz#6810 stored an update of some
//! counters wrongly: the change it carried as the counter's value, or a
//! value added to it. History does not tell those versions from right ones,
//! and a store may go back to such a build and forward again. So a build
//! that reads updates by their link's version says so: such an update it stored
//! of a number those builds may misread lies in a range; one outside every range
//! may have been stored by an older build. A range does not prove a value right:
//! it may have counted on from a damaged one, or come from an older client that
//! wrote it under another version. A build adds a range of its own at its first such
//! update after an open and never extends an earlier one, since an older
//! build may have written in between. Other commits inside a range carry no
//! such update of an older build: one store has one writer.
//!
//! Encoding `pending_versions.v1` (a replica): the row `_jazz_meta (k =
//! 'pending_versions.v1', v)`, where `v` is a BLOB of 24-byte entries by
//! ascending tx: a local tx (u64, big endian), then the 16-byte id of the
//! schema version the pending commits from that tx up to the next entry's
//! were made under. The upstream reads a commit by the version its link
//! declares, which after an upgrade of the app is no longer the one an
//! offline write was made under. A pending commit before the first entry was
//! made by an older build, under a version nobody recorded. (One an older
//! build made after an entry, when the app went back to it for a while, is
//! taken for that entry's: it cannot be told apart.)

use super::sync::ACCEPTED;
use super::*;
use crate::values::Counting;

const TOTALS_TABLE: &str = "_jazz_counter_totals_v1";
const TOTALS_DDL: &str = "CREATE TABLE IF NOT EXISTS _jazz_counter_totals_v1 \
     (first INTEGER PRIMARY KEY, last INTEGER NOT NULL)";

const PENDING_VERSIONS_META: &str = "pending_versions.v1";

/// The entries of `pending_versions.v1`.
pub(super) type PendingVersions = Vec<(u64, crate::ids::SchemaVersionId)>;

/// `pending_versions.v1` as last read or written, and the connection's
/// rollback count ([`crate::values::rollbacks`]) then: once that moves, the
/// row may no longer say this and is read again.
#[derive(Default)]
pub(super) struct KnownPendingVersions {
    pub(super) entries: PendingVersions,
    rollbacks: u64,
}

fn encode_versions(entries: &PendingVersions) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(entries.len() * 24);
    for (tx, version) in entries {
        bytes.extend(tx.to_be_bytes());
        bytes.extend(version.as_bytes());
    }
    bytes
}

fn decode_versions(bytes: &[u8]) -> Option<PendingVersions> {
    let mut entries = PendingVersions::new();
    for entry in bytes.chunks(24) {
        let (tx, version) = entry.split_first_chunk::<8>()?;
        let tx = u64::from_be_bytes(*tx);
        if entries.last().is_some_and(|(last, _)| *last >= tx) {
            return None;
        }
        entries.push((
            tx,
            crate::ids::SchemaVersionId::from_bytes(version.try_into().ok()?),
        ));
    }
    Some(entries)
}

/// A stored name as an app wrote it, for a message.
fn logical(stored: &str) -> &str {
    stored.split('~').next().unwrap_or(stored)
}

fn described(counting: Option<Counting>) -> &'static str {
    match counting {
        Some(Counting::Changes) => "a counter",
        Some(Counting::Plain) => "a plain number",
        Some(Counting::Disputed) | None => "a number the app's versions disagree on",
    }
}

fn unknown_version(column: &str) -> String {
    format!(
        "{column} is a counter in some of the app's schema versions and a plain number in others, \
         and the version this update was made under is not known"
    )
}

/// The refusal, at a replica, of an update its upstream would misread for
/// `why`. It may be one sent before whose fate never arrived, and the
/// upstream would recognise that one, but would apply it misread if it never
/// had it: this store cannot ask which it is.
fn maybe_applied(why: String) -> Error {
    rejected_for(
        Reason::OutcomeUnknown,
        format!(
            "an update was not sent on, because its server would misread it if it does not have \
             it yet: {why}. The server may already have applied it, so read the row before \
             making the update again"
        ),
    )
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// How this store's current version declares stored column `column` of
    /// stored table `table`.
    fn owner_counting(&self, table: &str, column: &str) -> Option<Counting> {
        self.owner()
            .by_stored(table)?
            .by_stored_column(column)?
            .counting
    }

    /// Whether admitted versions disagree on whether the column counts.
    fn disputed(&self, table: &str, column: &str) -> bool {
        self.physical()
            .tables
            .get(table)
            .and_then(|table| table.by_stored_column(column))
            .is_some_and(|column| column.counting == Some(Counting::Disputed))
    }

    /// Before an update of number `column`, read as `column.counting` says,
    /// applies at `seq`: refuse it where that reading is not known, or where
    /// this store's upstream would read it otherwise, and record it where an
    /// older build may have misread it.
    pub(super) async fn admit_number(
        &self,
        table: &Table,
        column: &crate::values::Column,
        seq: u64,
    ) -> Result<(), Error> {
        let name = format!("`{}.{}`", logical(&table.stored), logical(&column.stored));
        let owner = self.owner_counting(&table.stored, &column.stored);
        if self.client().is_some() {
            // The upstream reads every commit by the version this link
            // declares, the owner's. Whether it already applied this one,
            // passed on by an earlier relay, is not known here.
            if column.counting == Some(Counting::Disputed) {
                return Err(maybe_applied(unknown_version(&name)));
            }
            if owner.is_some() && column.counting.is_some() && owner != column.counting {
                return Err(maybe_applied(format!(
                    "{name} is {} in the schema version it was made under and {} in the one \
                     this client syncs by",
                    described(column.counting),
                    described(owner),
                )));
            }
            return Ok(());
        }
        if column.counting == Some(Counting::Disputed) {
            return Err(rejected(unknown_version(&name)));
        }
        let misread = (column.counting == Some(Counting::Changes) && owner != column.counting)
            || self.disputed(&table.stored, &column.stored);
        if misread && self.me.get() == ACCEPTED {
            self.record_total(seq).await?;
        }
        Ok(())
    }

    /// Put `seq` in this open's range of `counter_totals.v1`.
    async fn record_total(&self, seq: u64) -> Result<(), Error> {
        if !self.has_table(TOTALS_TABLE).await? {
            self.exec(TOTALS_DDL, []).await.map_err(storage)?;
            self.created_table(TOTALS_TABLE);
        }
        // The position noted may be one no commit took (a write that was
        // refused, a staging overlay undone), and a clock set back since then
        // draws this one below it. Committed positions only rise, so the
        // lower of the two still starts after every earlier open's range.
        let first = self.totals_from.get().map_or(seq, |from| from.min(seq));
        self.totals_from.set(Some(first));
        self.exec(
            "INSERT INTO _jazz_counter_totals_v1 (first, last) VALUES (?1, ?2) \
             ON CONFLICT (first) DO UPDATE SET last = MAX(last, excluded.last)",
            [first as i64, seq as i64],
        )
        .await
        .map_err(storage)?;
        Ok(())
    }

    /// The stored `pending_versions.v1`.
    pub(super) async fn load_pending_versions(&self) -> Result<KnownPendingVersions, Error> {
        let rollbacks = crate::values::rollbacks(&self.conn);
        let entries = match self
            .conn
            .cached_row(
                "SELECT v FROM _jazz_meta WHERE k = ?1",
                [PENDING_VERSIONS_META],
                |r| r.get::<_, Vec<u8>>(0),
            )
            .await
        {
            Ok(bytes) => decode_versions(&bytes).ok_or_else(|| {
                crate::format::unsupported("bad pending_versions.v1 in _jazz_meta")
            })?,
            Err(crate::storage::SqlError::QueryReturnedNoRows) => PendingVersions::new(),
            Err(error) => return Err(storage(error)),
        };
        Ok(KnownPendingVersions { entries, rollbacks })
    }

    /// Record that pending commit `tx`, being stored, was made under the
    /// current version, where the last entry does not say so already.
    pub(super) async fn note_pending_version(&self, tx: u64) -> Result<(), Error> {
        let version = self.owner_version.get();
        let rollbacks = crate::values::rollbacks(&self.conn);
        if self.client().expect("client").pending_versions.rollbacks != rollbacks {
            let stored = self.load_pending_versions().await?;
            self.client_mut().expect("client").pending_versions = stored;
        }
        let kept = {
            let client = self.client().expect("client");
            let versions = &client.pending_versions.entries;
            if versions
                .last()
                .is_some_and(|(from, last)| *last == version && *from < tx)
            {
                return Ok(());
            }
            // Of the entries at or before the oldest pending commit only the
            // last still covers one.
            let oldest = client.oldest_pending().unwrap_or(tx);
            let covering = versions.iter().rposition(|(from, _)| *from <= oldest);
            let mut kept = versions[covering.unwrap_or(0)..].to_vec();
            kept.retain(|(from, _)| *from < tx);
            kept.push((tx, version));
            kept
        };
        self.exec(
            "INSERT OR REPLACE INTO _jazz_meta (k, v) VALUES (?1, ?2)",
            crate::storage::params![PENDING_VERSIONS_META, encode_versions(&kept)],
        )
        .await
        .map_err(storage)?;
        self.client_mut().expect("client").pending_versions.entries = kept;
        Ok(())
    }

    /// The version pending commit `tx` was made under, if recorded.
    pub(super) fn version_written(
        versions: &PendingVersions,
        tx: u64,
    ) -> Option<crate::ids::SchemaVersionId> {
        let at = versions.partition_point(|(from, _)| *from <= tx);
        at.checked_sub(1).map(|at| versions[at].1)
    }

    /// Whether `ops` update a number `read_by` lacks and versions disagree
    /// on: an upstream that reads by it refuses them.
    pub(super) fn updates_unread_number(&self, ops: &[StagedOp], read_by: &Schema) -> bool {
        ops.iter().any(|op| {
            let (StagedOp::Update(table, _, cells, _) | StagedOp::Upsert(table, _, cells, _, _)) =
                op
            else {
                return false;
            };
            cells.keys().any(|column| {
                self.disputed(table, column)
                    && read_by
                        .by_stored(table)
                        .and_then(|table| table.by_stored_column(column))
                        .is_none()
            })
        })
    }

    /// Why pending commit `tx`, reloaded, must not be sent: it updates a
    /// number its writer's version declared otherwise than `reader`, the
    /// version its upstream reads it by, whose schema is `read_by`, or one
    /// that versions disagree on when the writer's is not known.
    pub(super) fn misread_pending(
        &self,
        versions: &PendingVersions,
        tx: u64,
        ops: &[StagedOp],
        reader: crate::ids::SchemaVersionId,
        read_by: &Schema,
    ) -> Option<Error> {
        let written = Self::version_written(versions, tx);
        if written == Some(reader) {
            return None;
        }
        let written = written.and_then(|version| self.governed(version));
        for op in ops {
            let (StagedOp::Update(table, _, cells, _) | StagedOp::Upsert(table, _, cells, _, _)) =
                op
            else {
                continue;
            };
            for column in cells.keys() {
                let now = read_by
                    .by_stored(table)
                    .and_then(|table| table.by_stored_column(column)?.counting);
                let Some(now) = now else {
                    continue;
                };
                let then = written
                    .as_ref()
                    .and_then(|schema| schema.by_stored(table)?.by_stored_column(column)?.counting);
                let misread = match then {
                    Some(then) => then != now,
                    None => self.disputed(table, column),
                };
                if misread {
                    let name = format!("`{}.{}`", logical(table), logical(column));
                    let why = match then {
                        Some(then) => format!(
                            "{name} was {} in the schema version it was made under and is {} in \
                             the app's current one",
                            described(Some(then)),
                            described(Some(now)),
                        ),
                        None => unknown_version(&name),
                    };
                    return Some(maybe_applied(why));
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `pending_versions.v1`, byte for byte.
    #[test]
    fn pending_versions_keep_their_encoding() {
        let version = |byte| crate::ids::SchemaVersionId::from_bytes([byte; 16]);
        let entries = vec![(1, version(0xaa)), (0x0102, version(0xbb))];
        let mut bytes = vec![0, 0, 0, 0, 0, 0, 0, 1];
        bytes.extend([0xaa; 16]);
        bytes.extend([0, 0, 0, 0, 0, 0, 1, 2]);
        bytes.extend([0xbb; 16]);
        assert_eq!(encode_versions(&entries), bytes);
        assert_eq!(decode_versions(&bytes), Some(entries));
        assert_eq!(decode_versions(&[]), Some(Vec::new()));
        assert_eq!(decode_versions(&bytes[..30]), None, "a cut entry");
        let swapped = [&bytes[24..], &bytes[..24]].concat();
        assert_eq!(decode_versions(&swapped), None, "entries out of order");
    }
}
