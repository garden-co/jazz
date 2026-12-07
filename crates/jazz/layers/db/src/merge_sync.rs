//! Encrypted text merges on the wire (SPEC 8 §8.3, §8.4, E2EE §5.7), on a
//! link that negotiated `FEATURE_ENCRYPTED_TEXT_MERGE`.
//!
//! - **With every row.** An accepted image of a table with encrypted text
//!   columns carries, per cell whose origin has a mark or a copy, a
//!   [`MergeAnnotation`] (the derived origin), and ships with the origin's
//!   mark and resolution rows ([`Store::merge_extras`]). Rows without marks
//!   pay one indexed lookup per encrypted text cell, on the authority;
//!   nothing on a relay, which passes on what it was told.
//! - **With a writer's fate.** The commit's mark and copy rows, the
//!   annotations of the rows it wrote and the merge inputs of its marks,
//!   eagerly ([`Store::fate_extras`]), in the same message as the fate.
//! - **On request.** `FetchMergeInputs` ([`Store::merge_inputs`]).
//!
//! ```text
//!   image at S ──► per encrypted text cell: origin ──┬─ Unmarked: nothing
//!                                                    └─ marked: annotation
//!                                                        + mark, resolution
//! ```
//!
//! Only the authority derives origins. A relay ships the annotations its
//! upstream gave it, from the same bounded cache; a cell it cannot tell the
//! origin of ships `Unknown`, never bare (its replica would show a pending
//! cell's value as sent), and the row is asked for whole upstream and
//! shipped again once annotated.

use super::*;
use crate::db::text_marks::{CellOrigin, sealed_text};
use jazz_model::schema::MERGE_RESOLUTIONS_TABLE;

/// What ships besides some rows: merge rows and history versions, and the
/// annotations of every image involved.
#[derive(Default, Debug)]
pub(crate) struct MergeExtras {
    pub(crate) images: Vec<Image>,
    pub(crate) merges: Vec<MergeAnnotation>,
    /// Seqs of the history versions among `images`, for their tx ids.
    pub(crate) history: BTreeSet<u64>,
    /// Their tx ids, once looked up ([`Store::with_tx_ids`]).
    pub(crate) tx_ids: Vec<TxName>,
    /// An origin or input this store could not establish (a relay without
    /// the annotation or the row): what ships is incomplete.
    pub(crate) incomplete: bool,
}

impl MergeExtras {
    fn push_image(&mut self, image: Image) {
        if !self.images.iter().any(|known| {
            known.table == image.table
                && known.id == image.id
                && known.key == image.key
                && known.at == image.at
        }) {
            self.images.push(image);
        }
    }

    fn push_merge(&mut self, merge: MergeAnnotation) {
        if !self.merges.contains(&merge) {
            self.merges.push(merge);
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.images.is_empty() && self.merges.is_empty()
    }
}

/// A session's reading rights: its policies and identity (`None`: reads
/// everything).
pub(crate) type Reader<'a> = (&'a Schema, Option<AuthorSubject>);

/// A branch view over a base a session reads through, for its root table:
/// the result rows it holds. A base row among them that no head row masks
/// is read through the view (SPEC 11, the read policy over the effective
/// view), not on its own key.
#[derive(Clone, Debug)]
pub(crate) struct ViewBase {
    /// The root table's stored name.
    pub(crate) table: String,
    pub(crate) head: Vec<u8>,
    pub(crate) base: Vec<u8>,
    /// The root rows the view's result holds.
    pub(crate) rows: ViewRows,
    /// A frozen base's cut: the view shows the base row as of it, so its
    /// cell's origin is judged there, never at the base's current version.
    pub(crate) cut: Option<Cut>,
    /// The live read's result waits for large-value chunks, so it may hold
    /// rows it no longer would: nothing is admitted through it until it
    /// has run again (fan-out re-checks what it refused meanwhile).
    pub(crate) awaiting: bool,
}

/// The rows a view's result holds: a live read's, looked up in its group
/// only when asked (fan-out keeps no copy of them), or an answer's own.
#[derive(Clone, Debug)]
pub(crate) enum ViewRows {
    Live(std::rc::Weak<fanout::GroupSlot>),
    Answer(std::rc::Rc<HashSet<RowUuid>>),
}

impl ViewRows {
    fn contains(&self, row: RowUuid) -> bool {
        match self {
            ViewRows::Live(group) => group
                .upgrade()
                .is_some_and(|group| group.borrow().rows.iter().any(|held| held.id == row)),
            ViewRows::Answer(rows) => rows.contains(&row),
        }
    }
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Whether the reader sees `stored`'s row `row` on `key` as the base
    /// row of one of `views`: its result holds the row, and no head row
    /// masks it there.
    pub(crate) async fn seen_through_view(
        &self,
        (stored, row, key): (&str, RowUuid, &[u8]),
        views: &[ViewBase],
    ) -> Result<bool, Error> {
        for view in views.iter().filter(|view| {
            !view.awaiting
                && view.table == stored
                && view.base == key
                && view.head != key
                && view.rows.contains(row)
        }) {
            if self.current_image(stored, row, &view.head).await?.is_none()
                && !self.is_withheld(stored, row, &view.head).await?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Whether one of the live `views` (a live base, not waiting for
    /// chunks) shows `stored`'s row `row` on base key `key` now, at
    /// `version`: the view's own query, narrowed to the row, run again
    /// under its reader returns it at that version. What a row asked for
    /// whole may ship through a view is exactly what the view shows.
    pub(crate) async fn live_view_shows(
        &self,
        (stored, row, key): (&str, RowUuid, &[u8]),
        version: Pos,
        views: &[ViewBase],
    ) -> Result<bool, Error> {
        for view in views.iter().filter(|view| {
            view.cut.is_none()
                && !view.awaiting
                && view.table == stored
                && view.base == key
                && view.head != key
        }) {
            let ViewRows::Live(group) = &view.rows else {
                continue;
            };
            let Some(group) = group.upgrade() else {
                continue;
            };
            let (prepared, reader, read) = group.borrow().rerun();
            if self
                .run(&prepared.narrowed(&[row]), reader, &read)
                .await?
                .iter()
                .any(|shown| shown.id == row && shown.seq == version)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// `extras` with the tx ids of its history versions.
    pub(crate) async fn with_tx_ids(&self, mut extras: MergeExtras) -> Result<MergeExtras, Error> {
        if !extras.history.is_empty() {
            extras.tx_ids = self.tx_ids(&extras.history).await?;
        }
        Ok(extras)
    }

    /// On a relay, ask its upstream for a row whole once (until it
    /// arrives): a marked row it holds no annotation for.
    pub(crate) async fn ask_annotated(&self, row: WholeRow) -> Result<(), Error> {
        let asked = self
            .client()
            .is_none_or(|client| client.whole.contains_key(&row));
        if !asked {
            self.ask_whole(row, 0).await?;
        }
        Ok(())
    }

    /// Whether this store can tell the origin of every encrypted text cell
    /// of `image`.
    pub(crate) async fn merge_known(&self, image: &Image) -> Result<bool, Error> {
        let row = RowUuid::from_bytes(image.id);
        for column in self.sealed_columns(&image.table) {
            if self
                .shipped_origin((&image.table, row, &image.key), &column, image.at.seq)
                .await?
                .is_none()
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The optional wire features of this store's upstream link.
    pub(crate) fn upstream_features(&self) -> crate::wire::WireFeatures {
        self.client()
            .and_then(|client| {
                client
                    .port
                    .transport
                    .borrow()
                    .as_ref()
                    .map(|transport| transport.borrow().features())
            })
            .unwrap_or(crate::wire::FEATURE_NONE)
    }

    /// Ask the upstream for a cell's merge inputs (SPEC 8 §8.4), over a link
    /// that negotiated encrypted text merges. `false` when there is no
    /// such link.
    pub(crate) fn fetch_merge_upstream(&self, fetch: &MergeFetch) -> bool {
        if !self.merges_on_link(self.upstream_features()) {
            return false;
        }
        let Some(client) = self.client() else {
            return false;
        };
        let message = SyncMessage::FetchMergeInputs {
            table: fetch.table.clone(),
            branch: fetch.branch.clone(),
            row: fetch.row,
            column: fetch.column.clone(),
            at: fetch.at,
        };
        let mut outbox = client.port.queues.outbox.borrow_mut();
        if !outbox.iter().any(|queued| {
            matches!((queued, &message), (
                SyncMessage::FetchMergeInputs { table, branch, row, column, at },
                SyncMessage::FetchMergeInputs { table: t, branch: b, row: r, column: c, at: a },
            ) if table == t && branch == b && row == r && column == c && at == a)
        }) {
            outbox.push(message);
        }
        true
    }

    /// Whether this build and session `index`'s link take part in
    /// encrypted text merges.
    pub(crate) fn merges_on_link(&self, features: crate::wire::WireFeatures) -> bool {
        cfg!(feature = "e2ee-text-merge")
            && features & crate::wire::FEATURE_ENCRYPTED_TEXT_MERGE != 0
            && self.owner().tables.contains_key(MERGE_RESOLUTIONS_TABLE)
    }

    /// The stored encrypted text columns of stored table `stored`.
    pub(crate) fn sealed_columns(&self, stored: &str) -> Vec<String> {
        if stored == self.merge_table().map(|t| t.stored).unwrap_or_default() {
            return Vec::new();
        }
        self.stored_view()
            .table(stored)
            .map(|table| {
                table
                    .columns
                    .iter()
                    .filter(|column| sealed_text(column))
                    .map(|column| column.name.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The SQL of one cell's merge rows on branch `key` (the merge table's
    /// own rows are unbranched), parameters `?1`–`?4`, with its parameters.
    async fn merge_cell(
        &self,
        (stored, row, key): (&str, RowUuid, &[u8]),
        column: &str,
    ) -> Result<(Table, String, Vec<Option<Sql>>), Error> {
        let merges = self.merge_table()?;
        let (table_id, column_id) = self.cell_identities(stored, column).await?;
        let col = |name: &str| quote(merges.stored_name(name));
        let cell = format!(
            "{} = ?1 AND {} = ?2 AND {} = ?3 AND {} = ?4 AND _branch = X''",
            col("tableId"),
            col("rowId"),
            col("columnId"),
            col("branch"),
        );
        let bind = |value: Value| crate::values::to_sql(&value);
        let params = vec![
            bind(Value::Uuid(table_id))?,
            bind(Value::Uuid(row.0))?,
            bind(Value::Uuid(column_id))?,
            bind(Value::Bytes(key.to_vec()))?,
        ];
        Ok((merges, cell, params))
    }

    /// The cell's merge rows at seq `at` of the given roles.
    pub(crate) async fn merge_rows_at(
        &self,
        cell: (&str, RowUuid, &[u8]),
        column: &str,
        at: u64,
        roles: &[&str],
    ) -> Result<Vec<Image>, Error> {
        let (merges, filter, params) = self.merge_cell(cell, column).await?;
        let roles = roles
            .iter()
            .map(|role| format!("'{role}'"))
            .collect::<Vec<_>>()
            .join(", ");
        let filter = format!(
            "{filter} AND {at_col} = ?5 AND {role} IN ({roles})",
            at_col = quote(merges.stored_name("at")),
            role = quote(merges.stored_name("role")),
        );
        let at = crate::values::to_sql(&Value::I64(at as i64))?;
        let mut bound: Vec<&dyn crate::storage::ToSql> = params
            .iter()
            .map(|p| p as &dyn crate::storage::ToSql)
            .collect();
        bound.push(&at);
        self.images_where(&merges.stored, false, &filter, &bound)
            .await
    }

    /// Whether the cell has a mark or a copy at or before `image` here.
    async fn has_merge_rows(
        &self,
        cell: (&str, RowUuid, &[u8]),
        column: &str,
        image: u64,
    ) -> Result<bool, Error> {
        let (merges, filter, params) = self.merge_cell(cell, column).await?;
        let sql = format!(
            "SELECT 1 FROM {} WHERE {filter} AND {role} IN ('mark', 'copy') AND {at} <= ?5 LIMIT 1",
            quote(&merges.stored),
            role = quote(merges.stored_name("role")),
            at = quote(merges.stored_name("at")),
        );
        let [t, r, c, b] = <[Option<Sql>; 4]>::try_from(params).expect("four");
        Ok(self
            .conn
            .cached_row(
                &sql,
                crate::storage::params![t, r, c, b, image as i64],
                |r| r.get::<_, i64>(0),
            )
            .await
            .optional()
            .map_err(storage)?
            .is_some())
    }

    /// Where an encrypted text cell of the image at `image` gets its
    /// value, to tell a replica: on the authority, derived
    /// ([`Store::cell_origin`]); elsewhere, as its upstream told this
    /// store, with a resolution that arrived since. `None`: this store
    /// cannot tell (a relay holding marks of the cell but no annotation).
    pub(crate) async fn shipped_origin(
        &self,
        cell: (&str, RowUuid, &[u8]),
        column: &str,
        image: u64,
    ) -> Result<Option<CellOrigin>, Error> {
        if self.authority.get() {
            return self.cell_origin(cell, column, image).await.map(Some);
        }
        let cached = self
            .origins
            .borrow()
            .get(&(
                (
                    cell.0.to_owned(),
                    cell.1,
                    cell.2.to_vec(),
                    column.to_owned(),
                ),
                image,
            ))
            .cloned();
        Ok(match cached {
            Some(CellOrigin::Pending(key, at)) => {
                let resolved = !self
                    .merge_rows_at((cell.0, cell.1, &key), column, at, &["resolution"])
                    .await?
                    .is_empty();
                Some(if resolved {
                    CellOrigin::Resolved(key, at)
                } else {
                    CellOrigin::Pending(key, at)
                })
            }
            Some(CellOrigin::Unknown) => None,
            Some(origin) => Some(origin),
            // No annotation: the cell's own mark or copy rows here decide.
            // Every marked cell ships with its newest one, which stays as
            // long as the row does (`INV-E2EE-MERGE-7`), and no store from
            // before the feature holds such a row at all (it refuses the
            // schema). So none here is unmarked; one here without an
            // annotation cannot be told.
            None if self.has_merge_rows(cell, column, image).await? => None,
            None => Some(CellOrigin::Unmarked),
        })
    }

    /// Note the annotations an upstream sent (SPEC 8 §8.4.1): this store
    /// shows and passes on those cells by them.
    pub(crate) fn note_received_origins(&self, merges: &[MergeAnnotation]) {
        // The authority derives its own.
        if self.authority.get() {
            return;
        }
        let mut origins = self.origins.borrow_mut();
        for merge in merges {
            origins.insert(
                (
                    (
                        merge.table.clone(),
                        RowUuid::from_bytes(merge.id),
                        merge.key.clone(),
                        merge.column.clone(),
                    ),
                    merge.at,
                ),
                merge.origin.clone(),
            );
        }
    }

    /// Evictions of every merge row of `stored`'s row on branch `key`, for
    /// a reader that lost the row: they read as it does (R19). None for a
    /// table without encrypted text columns.
    pub(crate) async fn merge_rows_of_target(
        &self,
        stored: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<Vec<SyncMessage>, Error> {
        let merges = self.merge_table().map(|t| t.stored).unwrap_or_default();
        Ok(self
            .merge_row_ids_of_target(stored, row, key)
            .await?
            .into_iter()
            .map(|id| SyncMessage::AccessLost {
                table: merges.clone(),
                id: *id.0.as_bytes(),
                key: Vec::new(),
                hidden: false,
            })
            .collect())
    }

    /// Whether `table`'s row `row` is a mark or copy row whose target row
    /// this store holds an image of: it may not be dropped while the
    /// target stays (`INV-E2EE-MERGE-7`). A resolution row may.
    pub(crate) async fn merge_target_held(&self, table: &str, row: RowUuid) -> Result<bool, Error> {
        if !cfg!(feature = "e2ee-text-merge") || self.authority.get() {
            return Ok(false);
        }
        let Ok(merges) = self.merge_table() else {
            return Ok(false);
        };
        if table != merges.stored {
            return Ok(false);
        }
        let Some(image) = self.current_image(table, row, &[]).await? else {
            return Ok(false);
        };
        let cell = |name: &str| small_merge_cell(&merges, &image, name);
        let (
            Some(Sql::Blob(table_id)),
            Some(Sql::Blob(target)),
            Some(Sql::Blob(key)),
            Some(Sql::Text(role)),
        ) = (cell("tableId"), cell("rowId"), cell("branch"), cell("role"))
        else {
            return Ok(false);
        };
        if role == b"resolution" {
            return Ok(false);
        }
        let (Ok(table_id), Ok(target)) = (
            uuid::Uuid::from_slice(&table_id),
            uuid::Uuid::from_slice(&target),
        ) else {
            return Ok(false);
        };
        let Some(target_table) = self.merge_target(table_id).await? else {
            return Ok(false);
        };
        Ok(self
            .current_image(&target_table.stored, RowUuid(target), &key)
            .await?
            .is_some())
    }

    /// The ids of every merge row of `stored`'s row on branch `key`: none
    /// for a table without encrypted text columns.
    pub(crate) async fn merge_row_ids_of_target(
        &self,
        stored: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<Vec<RowUuid>, Error> {
        if !cfg!(feature = "e2ee-text-merge") || self.sealed_columns(stored).is_empty() {
            return Ok(Vec::new());
        }
        let merges = self.merge_table()?;
        let (table_id, _) = self
            .cell_identities(stored, &self.sealed_columns(stored)[0])
            .await?;
        let filter = format!(
            "{} = ?1 AND {} = ?2 AND {} = ?3",
            quote(merges.stored_name("tableId")),
            quote(merges.stored_name("rowId")),
            quote(merges.stored_name("branch")),
        );
        let bind = |value: Value| crate::values::to_sql(&value);
        let (t, r, b) = (
            bind(Value::Uuid(table_id))?,
            bind(Value::Uuid(row.0))?,
            bind(Value::Bytes(key.to_vec()))?,
        );
        Ok(self
            .images_where(&merges.stored, false, &filter, &[&t, &r, &b])
            .await?
            .into_iter()
            .map(|image| RowUuid::from_bytes(image.id))
            .collect())
    }

    /// The cell's newest mark or copy row at or before `image` on the
    /// image's own branch. It is admitted with the image, by the read that
    /// admitted the image (through a branch view, the view's), not by R19
    /// on its own key: a replica holding the image always holds the
    /// evidence that the cell is marked (`INV-E2EE-MERGE-7`), or it would
    /// read the value as sent as the effective one.
    async fn entry_row(
        &self,
        cell: (&str, RowUuid, &[u8]),
        column: &str,
        image: u64,
        _reader: Reader<'_>,
        extras: &mut MergeExtras,
    ) -> Result<(), Error> {
        let (merges, filter, params) = self.merge_cell(cell, column).await?;
        let filter = format!(
            "{filter} AND {role} IN ('mark', 'copy') AND {at} <= ?5 ORDER BY {at} DESC LIMIT 1",
            role = quote(merges.stored_name("role")),
            at = quote(merges.stored_name("at")),
        );
        let image = image as i64;
        let mut bound: Vec<&dyn crate::storage::ToSql> = params
            .iter()
            .map(|p| p as &dyn crate::storage::ToSql)
            .collect();
        bound.push(&image);
        for row in self
            .images_where(&merges.stored, false, &filter, &bound)
            .await?
        {
            extras.push_image(row);
        }
        Ok(())
    }

    /// Note, for each encrypted text cell of the accepted `images` an
    /// upstream that negotiated the feature sent, that it is unmarked,
    /// unless an annotation said otherwise: the upstream annotates every
    /// cell whose origin has a mark or copy (SPEC 8 §8.4.1).
    pub(crate) fn note_unmarked(&self, images: &[Image]) {
        if self.authority.get() {
            return;
        }
        let mut origins = self.origins.borrow_mut();
        for image in images.iter().filter(|image| image.at.accepted()) {
            for column in self.sealed_columns(&image.table) {
                origins.insert_absent(
                    (
                        (
                            image.table.clone(),
                            RowUuid::from_bytes(image.id),
                            image.key.clone(),
                            column,
                        ),
                        image.at.seq,
                    ),
                    CellOrigin::Unmarked,
                );
            }
        }
    }

    /// The origin's mark and resolution rows the reader may read (R19). An
    /// inherited origin (on the base branch of `head`'s key) is read
    /// through the head (R19, SPEC 11): its rows ship with `head` whenever
    /// the reader may read `head`, even where it may not read the base
    /// row; so do those of a base row the reader sees through one of
    /// `views` (an uncopied inherited row). The base's versions, the
    /// mark's inputs, stay under the base row's read policy, so such a
    /// reader shows the base's resolution once there is one and the cell
    /// is `merge-pending` until then.
    async fn origin_rows(
        &self,
        head: &Image,
        column: &str,
        origin: &CellOrigin,
        (policies, policy): Reader<'_>,
        views: &[ViewBase],
        extras: &mut MergeExtras,
    ) -> Result<(), Error> {
        let (CellOrigin::Pending(key, at) | CellOrigin::Resolved(key, at)) = origin else {
            return Ok(());
        };
        let (stored, row) = (head.table.as_str(), RowUuid::from_bytes(head.id));
        let rows = self
            .merge_rows_at((stored, row, key), column, *at, &["mark", "resolution"])
            .await?;
        if rows.is_empty() && !self.authority.get() {
            extras.incomplete = true;
        }
        let merges = self.merge_table()?.stored;
        // Found once, for the first row R19 does not admit on its own key.
        let mut through_head = None;
        for image in rows {
            let admitted = readable_existing(
                self,
                policies,
                &merges,
                RowUuid::from_bytes(image.id),
                &image.key,
                policy,
            )
            .await?;
            if !admitted && through_head.is_none() {
                let through = (key != &head.key
                    && readable_version(self, policies, stored, row, &head.key, head.at, policy)
                        .await?)
                    || self
                        .seen_through_view((stored, row, &head.key), views)
                        .await?;
                through_head = Some(through);
            }
            if admitted || through_head == Some(true) {
                extras.push_image(image);
            }
        }
        Ok(())
    }

    /// The annotations and merge rows `image` ships with (SPEC 8 §8.4).
    /// `Ok(false)`: this store cannot tell some cell's origin (a relay
    /// without the annotation): the cell ships annotated `Unknown`, and the
    /// row must be asked for again upstream and shipped once it is known.
    /// `views`: the branch views the reader reads `image` through.
    pub(crate) async fn image_extras(
        &self,
        image: &Image,
        reader: Reader<'_>,
        views: &[ViewBase],
        extras: &mut MergeExtras,
    ) -> Result<bool, Error> {
        if !image.at.accepted() {
            return Ok(true);
        }
        let row = RowUuid::from_bytes(image.id);
        let mut known = true;
        for column in self.sealed_columns(&image.table) {
            let cell = (image.table.as_str(), row, image.key.as_slice());
            let Some(origin) = self.shipped_origin(cell, &column, image.at.seq).await? else {
                extras.push_merge(MergeAnnotation {
                    table: image.table.clone(),
                    id: image.id,
                    key: image.key.clone(),
                    at: image.at.seq,
                    column,
                    origin: CellOrigin::Unknown,
                });
                known = false;
                continue;
            };
            if origin == CellOrigin::Unmarked {
                continue;
            }
            // The cell's own newest mark or copy on the image's branch,
            // besides the origin's: a relay that loses the annotation then
            // still holds the evidence that the cell is marked (an
            // inherited cell's origin is on the base).
            self.entry_row(cell, &column, image.at.seq, reader, extras)
                .await?;
            self.origin_rows(image, &column, &origin, reader, views, extras)
                .await?;
            extras.push_merge(MergeAnnotation {
                table: image.table.clone(),
                id: image.id,
                key: image.key.clone(),
                at: image.at.seq,
                column,
                origin,
            });
        }
        Ok(known)
    }

    /// [`Self::image_extras`] for each of `images`: what they ship with,
    /// and the positions of those with a cell of unknown origin. `views`:
    /// the branch views the reader reads them through.
    pub(crate) async fn merge_extras(
        &self,
        images: &[Image],
        reader: Reader<'_>,
        views: &[ViewBase],
    ) -> Result<(MergeExtras, Vec<usize>), Error> {
        let mut extras = MergeExtras::default();
        let mut held = Vec::new();
        for (i, image) in images.iter().enumerate() {
            if !self.image_extras(image, reader, views, &mut extras).await? {
                held.push(i);
            }
        }
        Ok((extras, held))
    }

    /// Ship version `seq` of the row on `key` if the reader may read it
    /// there (its read policy over that version); with its annotations.
    async fn input_version(
        &self,
        (stored, row, key): (&str, RowUuid, &[u8]),
        seq: u64,
        reader: Reader<'_>,
        extras: &mut MergeExtras,
    ) -> Result<Option<Image>, Error> {
        let Some(image) = self.version_image(stored, row, key, Pos::at(seq)).await? else {
            if !self.authority.get() {
                extras.incomplete = true;
            }
            return Ok(None);
        };
        let (policies, policy) = reader;
        if !readable_version(self, policies, stored, row, key, image.at, policy).await? {
            return Ok(None);
        }
        extras.history.insert(seq);
        extras.push_image(image.clone());
        Ok(Some(image))
    }

    /// The merge inputs of the mark at `at` of cell `column` of `stored`'s
    /// row on branch `key` (SPEC 8 §8.4, `FetchMergeInputs`): the mark and
    /// its resolution, and, unless it is resolved, the versions its refs
    /// name with their annotations, recursing through each `Effective`
    /// input that is pending itself. Each version only as far as the
    /// reader may read it. `skip_own`: leave out the mark's own version
    /// (`sent`), which its writer holds. `asked`: a session asked for
    /// this mark (`FetchMergeInputs`), so its own inputs ship even when it
    /// is resolved: a replica asks for a resolved mark only when its
    /// resolution does not open there, and derives it instead (E2EE §5.7).
    /// The walk still recurses through unresolved marks only. `views`: the session's branch
    /// views; a mark or resolution of the walk R19 does not admit on its
    /// own key is admitted read through a head
    /// ([`Self::merge_row_through_head`]); the inputs never are.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn merge_inputs(
        &self,
        (stored, row, key): (&str, RowUuid, &[u8]),
        column: &str,
        at: u64,
        reader: Reader<'_>,
        skip_own: bool,
        asked: bool,
        views: &[ViewBase],
        extras: &mut MergeExtras,
    ) -> Result<(), Error> {
        let asked_for = (key.to_vec(), at);
        let mut todo = vec![asked_for.clone()];
        let mut seen = BTreeSet::new();
        let merges = self.merge_table()?;
        while let Some((key, at)) = todo.pop() {
            if !seen.insert((key.clone(), at)) {
                continue;
            }
            let rows = self
                .merge_rows_at((stored, row, &key), column, at, &["mark", "resolution"])
                .await?;
            let (policies, policy) = reader;
            let mut mark = None;
            let mut resolved = false;
            for image in rows {
                if !readable_existing(
                    self,
                    policies,
                    &merges.stored,
                    RowUuid::from_bytes(image.id),
                    &image.key,
                    policy,
                )
                .await?
                {
                    // Read through a head (R19): a mark or resolution only,
                    // never the base's versions it names, which stay
                    // under their own read policy (`input_version`). The
                    // predicate itself is the guard, whichever mark of
                    // the walk this is.
                    if self.merge_row_through_head(&image, views, reader).await? {
                        extras.push_image(image);
                    }
                    continue;
                }
                let role = small_merge_cell(&merges, &image, "role");
                match role {
                    Some(Sql::Text(role)) if role == b"resolution" => resolved = true,
                    Some(Sql::Text(role)) if role == b"mark" => mark = Some(image.clone()),
                    _ => {}
                }
                extras.push_image(image);
            }
            // A resolved mark needs nothing more, unless it is the one asked
            // for; one this reader may not read (or a relay lacks) ships
            // nothing.
            let wanted = !resolved || (asked && (key.clone(), at) == asked_for);
            let Some(mark) = mark.filter(|_| wanted) else {
                if wanted && !self.authority.get() {
                    extras.incomplete = true;
                }
                continue;
            };
            let refs =
                ["base", "held", "sent"].map(|name| match small_merge_cell(&merges, &mark, name) {
                    Some(Sql::Blob(bytes)) => CellRef::decode(&bytes),
                    _ => None,
                });
            for cell in refs.into_iter().flatten() {
                match cell {
                    CellRef::Sent(from, seq) => {
                        if skip_own && from == key && seq == at {
                            continue;
                        }
                        if let Some(image) = self
                            .input_version((stored, row, &from), seq, reader, extras)
                            .await?
                        {
                            Box::pin(self.image_extras(&image, reader, &[], extras)).await?;
                        }
                    }
                    CellRef::Effective(from, seq) => {
                        // The version of the row on `from` as of `seq`.
                        let Some(version) =
                            self.version_at_or_before(stored, row, &from, seq).await?
                        else {
                            if !self.authority.get() {
                                extras.incomplete = true;
                            }
                            continue;
                        };
                        // The ref names that version: a relay holding only
                        // an older one asks its upstream for it.
                        if version != seq && !self.authority.get() {
                            extras.incomplete = true;
                            continue;
                        }
                        let Some(image) = self
                            .input_version((stored, row, &from), version, reader, extras)
                            .await?
                        else {
                            continue;
                        };
                        if !Box::pin(self.image_extras(&image, reader, &[], extras)).await? {
                            extras.incomplete = true;
                            continue;
                        }
                        // Pending itself: its own inputs.
                        if let Some(CellOrigin::Pending(origin, mark_at)) = self
                            .shipped_origin((stored, row, &from), column, version)
                            .await?
                        {
                            todo.push((origin, mark_at));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// What a writer's accepted commit at `seq` ships with its fate
    /// (SPEC 8 §8.3, §8.4): the commit's mark and copy rows, the
    /// annotations of the rows it wrote, and its marks' merge inputs,
    /// eagerly, all as far as the reader may read them.
    pub(crate) async fn fate_extras(
        &self,
        seq: u64,
        written: &[(String, RowUuid, Vec<u8>)],
        reader: Reader<'_>,
    ) -> Result<MergeExtras, Error> {
        let mut extras = MergeExtras::default();
        let merges = self.merge_table()?;
        // The commit's own merge rows are system writes at its seq.
        let mine = self
            .images_where(&merges.stored, false, "_clock = ?1", &[&(seq as i64)])
            .await?;
        let cell = |image: &Image, name: &str| small_merge_cell(&merges, image, name);
        let mut targets = BTreeSet::new();
        for image in &mine {
            let (Some(Sql::Blob(table_id)), Some(Sql::Blob(row)), Some(Sql::Blob(column_id))) = (
                cell(image, "tableId"),
                cell(image, "rowId"),
                cell(image, "columnId"),
            ) else {
                continue;
            };
            let Some(Sql::Blob(key)) = cell(image, "branch") else {
                continue;
            };
            let (Ok(table_id), Ok(row), Ok(column_id)) = (
                uuid::Uuid::from_slice(&table_id),
                uuid::Uuid::from_slice(&row),
                uuid::Uuid::from_slice(&column_id),
            ) else {
                continue;
            };
            let Some((stored, column)) = self.merge_target_cell(table_id, column_id).await? else {
                continue;
            };
            let row = RowUuid(row);
            if matches!(cell(image, "role"), Some(Sql::Text(role)) if role == b"mark") {
                self.merge_inputs(
                    (&stored, row, &key),
                    &column,
                    seq,
                    reader,
                    true,
                    false,
                    &[],
                    &mut extras,
                )
                .await?;
            }
            targets.insert((stored, row, key));
        }
        // Every row it wrote with encrypted text columns, not only those it
        // marked: a cell it did not write keeps an earlier mark as its
        // origin, which the writer cannot tell from its own image.
        for (stored, row, key) in written {
            if !self.sealed_columns(stored).is_empty() {
                targets.insert((stored.clone(), *row, key.clone()));
            }
        }
        // The rows it wrote, as of the commit: their annotations, whether
        // they ship or the writer installs its own image.
        for (stored, row, key) in targets {
            if let Some(image) = self.version_image(&stored, row, &key, Pos::at(seq)).await? {
                self.image_extras(&image, reader, &[], &mut extras).await?;
            }
        }
        Ok(extras)
    }

    /// The target rows (stored table, row) of the merge rows written
    /// after `since`: each is a change to its target row for a read
    /// resumed from `since` (SPEC 8 §8.4, §8.11). Nothing without the
    /// table.
    pub(crate) async fn merged_since(&self, since: u64) -> Result<Vec<(String, RowUuid)>, Error> {
        if !cfg!(feature = "e2ee-text-merge") {
            return Ok(Vec::new());
        }
        let Ok(merges) = self.merge_table() else {
            return Ok(Vec::new());
        };
        let newer = self
            .images_where(&merges.stored, false, "_clock > ?1", &[&(since as i64)])
            .await?;
        let mut out = Vec::new();
        for image in newer {
            let cell = |name: &str| small_merge_cell(&merges, &image, name);
            let (Some(Sql::Blob(table_id)), Some(Sql::Blob(row))) =
                (cell("tableId"), cell("rowId"))
            else {
                continue;
            };
            let (Ok(table_id), Ok(row)) = (
                uuid::Uuid::from_slice(&table_id),
                uuid::Uuid::from_slice(&row),
            ) else {
                continue;
            };
            if let Some(target) = self.merge_target(table_id).await? {
                out.push((target.stored, RowUuid(row)));
            }
        }
        Ok(out)
    }

    /// The watch key of the target row of `image`, when it is a row of
    /// `__e2ee_merge_resolutions`: the target's id watch, which every read
    /// holding the target row holds (SPEC 8 §8.4).
    pub(crate) async fn merge_row_target(&self, image: &Image) -> Result<Option<u64>, Error> {
        if !cfg!(feature = "e2ee-text-merge") {
            return Ok(None);
        }
        let Ok(merges) = self.merge_table() else {
            return Ok(None);
        };
        if image.table != merges.stored {
            return Ok(None);
        }
        let cell = |name: &str| small_merge_cell(&merges, image, name);
        let (Some(Sql::Blob(table_id)), Some(Sql::Blob(row))) = (cell("tableId"), cell("rowId"))
        else {
            return Ok(None);
        };
        let Ok(table_id) = uuid::Uuid::from_slice(&table_id) else {
            return Ok(None);
        };
        let Some(target) = self.merge_target(table_id).await? else {
            return Ok(None);
        };
        Ok(Some(wk((
            target.stored,
            "id".to_owned(),
            watch_key(&Sql::Blob(row)),
        ))))
    }

    /// Whether merge row `merge` (a mark or a resolution) belongs to the
    /// origin of a cell the reader reads through a head (R19 read through
    /// the head, SPEC 11): an inherited cell of a copy of the target row on
    /// another branch key that it may read, or the cell of a base row it
    /// sees through one of `views`. Looks only at the target row's current
    /// images (one per branch key it is on), never a scan.
    pub(crate) async fn merge_row_through_head(
        &self,
        merge: &Image,
        views: &[ViewBase],
        reader: Reader<'_>,
    ) -> Result<bool, Error> {
        if !cfg!(feature = "e2ee-text-merge") {
            return Ok(false);
        }
        let Some(MergeRowOf {
            table,
            column,
            row,
            key,
            at,
            role,
        }) = self.merge_row_of(merge).await?
        else {
            return Ok(false);
        };
        if role == "copy" {
            return Ok(false);
        }
        let (policies, policy) = reader;
        let inherits = async |head: &[u8]| -> Result<bool, Error> {
            let Some(image) = self.current_image(&table, row, head).await? else {
                return Ok(false);
            };
            Ok(image.at.accepted()
                && matches!(
                    self.shipped_origin((&table, row, head), &column, image.at.seq).await?,
                    Some(CellOrigin::Pending(from, mark) | CellOrigin::Resolved(from, mark))
                        if from == key && mark == at
                ))
        };
        // A copy of the row on another key whose cell inherits the mark,
        // readable there: the row's current images, one per branch key it
        // has a copy on.
        let id = row.0.as_bytes().to_vec();
        for head in self.images_where(&table, false, "id = ?1", &[&id]).await? {
            if head.key != key
                && inherits(&head.key).await?
                && readable(self, policies, &table, row, &head.key, policy).await?
            {
                return Ok(true);
            }
        }
        // The base row as a view shows it: as of a frozen base's cut, else
        // its current version; its cell's origin there.
        let inherits_at = async |view: &ViewBase| -> Result<bool, Error> {
            let Some(cut) = &view.cut else {
                return inherits(&key).await;
            };
            let Some((version, _)) = self.version_at(&table, row, &key, cut).await? else {
                return Ok(false);
            };
            Ok(version.accepted()
                && matches!(
                    self.shipped_origin((&table, row, &key), &column, version.seq).await?,
                    Some(CellOrigin::Pending(from, mark) | CellOrigin::Resolved(from, mark))
                        if from == key && mark == at
                ))
        };
        for view in views.iter().filter(|view| view.table == table) {
            // The base row itself, seen through the view: its own origin.
            if view.base == key
                && inherits_at(view).await?
                && self
                    .seen_through_view((&table, row, &key), std::slice::from_ref(view))
                    .await?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// What a merge row names: its target cell (stored table and column),
    /// row, branch key, seq and role. `None` for a row that names no
    /// encrypted text cell this store knows.
    pub(crate) async fn merge_row_of(&self, merge: &Image) -> Result<Option<MergeRowOf>, Error> {
        let Ok(merges) = self.merge_table() else {
            return Ok(None);
        };
        if merge.table != merges.stored {
            return Ok(None);
        }
        let cell = |name: &str| small_merge_cell(&merges, merge, name);
        let (
            Some(Sql::Blob(table_id)),
            Some(Sql::Blob(column_id)),
            Some(Sql::Blob(row)),
            Some(Sql::Blob(key)),
            Some(Sql::Integer(at)),
            Some(Sql::Text(role)),
        ) = (
            cell("tableId"),
            cell("columnId"),
            cell("rowId"),
            cell("branch"),
            cell("at"),
            cell("role"),
        )
        else {
            return Ok(None);
        };
        let (Ok(table_id), Ok(column_id), Ok(row)) = (
            uuid::Uuid::from_slice(&table_id),
            uuid::Uuid::from_slice(&column_id),
            uuid::Uuid::from_slice(&row),
        ) else {
            return Ok(None);
        };
        let Some((table, column)) = self.merge_target_cell(table_id, column_id).await? else {
            return Ok(None);
        };
        Ok(Some(MergeRowOf {
            table,
            column,
            row: RowUuid(row),
            key,
            at: at as u64,
            role: String::from_utf8_lossy(&role).into_owned(),
        }))
    }

    /// The stored table and column a merge row's `tableId` and `columnId`
    /// name, among the encrypted text columns.
    pub(crate) async fn merge_target_cell(
        &self,
        table_id: uuid::Uuid,
        column_id: uuid::Uuid,
    ) -> Result<Option<(String, String)>, Error> {
        let Some(table) = self.merge_target(table_id).await? else {
            return Ok(None);
        };
        for column in self.sealed_columns(&table.stored) {
            if self.cell_identities(&table.stored, &column).await?.1 == column_id {
                return Ok(Some((table.stored.clone(), column)));
            }
        }
        Ok(None)
    }
}

/// What a merge row names ([`Store::merge_row_of`]).
pub(crate) struct MergeRowOf {
    /// The target's stored table and column.
    pub(crate) table: String,
    pub(crate) column: String,
    pub(crate) row: RowUuid,
    /// The target's branch key.
    pub(crate) key: Vec<u8>,
    pub(crate) at: u64,
    pub(crate) role: String,
}

/// A small cell of a merge row's `image` (an identity, `branch`, `role`,
/// `at`, `kind` or a ref), as stored, by `merges`' column `name`. Never
/// `value` or `chain`: those may be chunked, and an image carries a
/// chunked cell as its descriptor, which `Sql::from` reads as NULL. They
/// are read whole through `Store::merge_value` (jazz#6589; the class:
/// jazz#6591). A chunked cell here is a corrupt row: absent, never NULL.
pub(crate) fn small_merge_cell(merges: &Table, image: &Image, name: &str) -> Option<Sql> {
    debug_assert!(
        !matches!(name, "value" | "chain"),
        "`{name}` may be chunked: read it through `Store::merge_value`"
    );
    let (_, cell) = image
        .cells
        .iter()
        .find(|(cell, _)| cell == merges.stored_name(name))?;
    match cell {
        Cell::Large(_) | Cell::Delta(_) => {
            debug_assert!(false, "a chunked `{name}` in a merge row");
            None
        }
        cell => Sql::try_from(cell).ok(),
    }
}

/// A `FetchMergeInputs` a relay could not answer whole from its store yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MergeFetch {
    pub(crate) table: String,
    pub(crate) branch: Vec<u8>,
    pub(crate) row: [u8; 16],
    pub(crate) column: String,
    pub(crate) at: u64,
}

/// Each `Rows` of `messages` as a `MergeRows` with the annotations of its
/// images among `merges`, where it has any (SPEC 8 §8.4.1). A message
/// without them stays `Rows`, byte for byte.
pub(crate) fn with_merges(
    messages: Vec<SyncMessage>,
    merges: Vec<MergeAnnotation>,
) -> Vec<SyncMessage> {
    if merges.is_empty() {
        return messages;
    }
    messages
        .into_iter()
        .map(|message| match message {
            SyncMessage::Rows { images, tx_ids } => {
                let mine: Vec<MergeAnnotation> = merges
                    .iter()
                    .filter(|merge| {
                        images.iter().any(|image| {
                            image.table == merge.table
                                && image.id == merge.id
                                && image.key == merge.key
                                && image.at == Pos::at(merge.at)
                        })
                    })
                    .cloned()
                    .collect();
                if mine.is_empty() {
                    SyncMessage::Rows { images, tx_ids }
                } else {
                    SyncMessage::MergeRows {
                        images,
                        merges: mine,
                        tx_ids,
                        fates: Vec::new(),
                    }
                }
            }
            other => other,
        })
        .collect()
}

/// Each accepted fate with extras joined with the `Rows` just ahead of it
/// (its merge rows and inputs) and their annotations into one
/// `MergeRows` (SPEC 8 §8.3, `INV-SYNC-53`); every other message as it is.
pub(crate) fn with_fate_extras(
    messages: Vec<SyncMessage>,
    mut extras: HashMap<TxId, MergeExtras>,
) -> Vec<SyncMessage> {
    if extras.is_empty() {
        return messages;
    }
    let mut out: Vec<SyncMessage> = Vec::with_capacity(messages.len());
    for message in messages {
        let SyncMessage::Fate {
            id,
            outcome,
            global,
        } = message
        else {
            out.push(message);
            continue;
        };
        let Some(found) = extras.remove(&id) else {
            out.push(SyncMessage::Fate {
                id,
                outcome,
                global,
            });
            continue;
        };
        // Its rows, if still just ahead (the relay drops an emptied one).
        let (images, tx_ids, mut merges) = match out.pop() {
            Some(SyncMessage::Rows { images, tx_ids }) => (images, tx_ids, Vec::new()),
            Some(SyncMessage::MergeRows {
                images,
                merges,
                tx_ids,
                fates,
            }) if fates.is_empty() => (images, tx_ids, merges),
            other => {
                out.extend(other);
                (Vec::new(), Vec::new(), Vec::new())
            }
        };
        for merge in found.merges {
            if !merges.contains(&merge) {
                merges.push(merge);
            }
        }
        out.push(SyncMessage::MergeRows {
            images,
            merges,
            tx_ids,
            fates: vec![(id, outcome, global)],
        });
    }
    out
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Ask the upstream for the merge inputs of the mark at `at` of
    /// `column` of `table`'s row `row` on branch key `key` (SPEC 8 §8.4,
    /// `FetchMergeInputs`); they arrive as rows. `false` when there is no
    /// upstream link that negotiated encrypted text merges.
    pub fn fetch_merge_inputs(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        column: &str,
        at: u64,
    ) -> Result<bool, Error> {
        let schema = self.operation_schema();
        let table = schema.table(table)?;
        let column = table
            .column(column)
            .ok_or_else(|| Error::new(ErrorCode::Schema, format!("no column {column}")))?;
        let inner = self.inner.without_overlay();
        let fetch = MergeFetch {
            table: table.stored.clone(),
            branch: key.to_vec(),
            row: *row.0.as_bytes(),
            column: column.stored.clone(),
            at,
        };
        let sent = inner.fetch_merge_upstream(&fetch);
        Ok(sent)
    }
}

#[cfg(feature = "testing")]
impl<Driver: SqlConnection + Send> Db<Driver> {
    /// The merge annotation this replica received for `column` of
    /// `table`'s row on branch key `key` in its image at seq `image`, if
    /// it still holds one.
    pub fn received_origin_for_test(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        column: &str,
        image: u64,
    ) -> Result<Option<CellOrigin>, Error> {
        let schema = self.operation_schema();
        let table = schema.table(table)?;
        let inner = self.inner.without_overlay();
        Ok(inner
            .origins
            .borrow()
            .get(&(
                (
                    table.stored.clone(),
                    row,
                    key.to_vec(),
                    table.stored_name(column).to_owned(),
                ),
                image,
            ))
            .cloned())
    }

    /// Drop every cell origin this store keeps in memory (an evicted
    /// cache, a restarted relay).
    pub fn forget_origins_for_test(&self) {
        *self.inner.without_overlay().origins.borrow_mut() = Default::default();
    }

    /// Every branch view of this store's sessions reads as waiting for
    /// large-value chunks (`on`), as a relay's can while chunks arrive:
    /// nothing is admitted through them meanwhile (E2EE R19 through the
    /// head).
    #[cfg(any(test, feature = "testing"))]
    pub fn views_awaiting_chunks_for_test(&self, on: bool) {
        self.inner.without_overlay().views_awaiting_for_test.set(on);
    }

    /// How many cell origins this store keeps in memory.
    pub fn origin_cache_len_for_test(&self) -> usize {
        self.inner.without_overlay().origins.borrow().len()
    }
}
