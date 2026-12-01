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
//! upstream gave it, from the same bounded cache; a marked row it holds no
//! annotation for is held back, never shipped bare (its replica would show
//! a pending cell's value as sent), and asked for whole upstream.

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

impl Store {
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
            Some(origin) => Some(origin),
            None if self.has_merge_rows(cell, column, image).await? => None,
            None => Some(CellOrigin::Unmarked),
        })
    }

    /// Note the annotations an upstream sent (SPEC 8 §8.4.1): this store
    /// shows and passes on those cells by them.
    pub(crate) fn note_received_origins(&self, merges: &[MergeAnnotation]) {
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

    /// The origin's mark and resolution rows the reader may read.
    async fn origin_rows(
        &self,
        (stored, row): (&str, RowUuid),
        column: &str,
        origin: &CellOrigin,
        (policies, policy): Reader<'_>,
        extras: &mut MergeExtras,
    ) -> Result<(), Error> {
        let (CellOrigin::Pending(key, at) | CellOrigin::Resolved(key, at)) = origin else {
            return Ok(());
        };
        let rows = self
            .merge_rows_at((stored, row, key), column, *at, &["mark", "resolution"])
            .await?;
        if rows.is_empty() && !self.authority.get() {
            extras.incomplete = true;
        }
        let merges = self.merge_table()?.stored;
        for image in rows {
            if readable_existing(
                self,
                policies,
                &merges,
                RowUuid::from_bytes(image.id),
                &image.key,
                policy,
            )
            .await?
            {
                extras.push_image(image);
            }
        }
        Ok(())
    }

    /// The annotations and merge rows `image` ships with (SPEC 8 §8.4).
    /// `Ok(false)`: the image may not ship yet, since this store cannot
    /// tell a marked cell's origin (a relay: hold it back).
    pub(crate) async fn image_extras(
        &self,
        image: &Image,
        reader: Reader<'_>,
        extras: &mut MergeExtras,
    ) -> Result<bool, Error> {
        if !image.at.accepted() {
            return Ok(true);
        }
        let row = RowUuid::from_bytes(image.id);
        for column in self.sealed_columns(&image.table) {
            let cell = (image.table.as_str(), row, image.key.as_slice());
            let Some(origin) = self.shipped_origin(cell, &column, image.at.seq).await? else {
                return Ok(false);
            };
            if origin == CellOrigin::Unmarked {
                continue;
            }
            self.origin_rows((&image.table, row), &column, &origin, reader, extras)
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
        Ok(true)
    }

    /// [`Self::image_extras`] for each of `images`: what they ship with,
    /// and the positions of those that may not ship yet.
    pub(crate) async fn merge_extras(
        &self,
        images: &[Image],
        reader: Reader<'_>,
    ) -> Result<(MergeExtras, Vec<usize>), Error> {
        let mut extras = MergeExtras::default();
        let mut held = Vec::new();
        for (i, image) in images.iter().enumerate() {
            if !self.image_extras(image, reader, &mut extras).await? {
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
    /// (`sent`), which its writer holds.
    pub(crate) async fn merge_inputs(
        &self,
        (stored, row, key): (&str, RowUuid, &[u8]),
        column: &str,
        at: u64,
        reader: Reader<'_>,
        skip_own: bool,
        extras: &mut MergeExtras,
    ) -> Result<(), Error> {
        let mut todo = vec![(key.to_vec(), at)];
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
                    continue;
                }
                let role = image.cells.iter().find_map(|(name, cell)| {
                    (name == merges.stored_name("role")).then(|| Sql::from(cell))
                });
                match role {
                    Some(Sql::Text(role)) if role == b"resolution" => resolved = true,
                    Some(Sql::Text(role)) if role == b"mark" => mark = Some(image.clone()),
                    _ => {}
                }
                extras.push_image(image);
            }
            // A resolved mark needs nothing more; one this reader may not
            // read (or a relay lacks) ships nothing.
            let Some(mark) = mark.filter(|_| !resolved) else {
                if !resolved && !self.authority.get() {
                    extras.incomplete = true;
                }
                continue;
            };
            let refs = ["base", "held", "sent"].map(|name| {
                mark.cells.iter().find_map(|(cell_name, cell)| {
                    (cell_name == merges.stored_name(name))
                        .then(|| match Sql::from(cell) {
                            Sql::Blob(bytes) => CellRef::decode(&bytes),
                            _ => None,
                        })
                        .flatten()
                })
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
                            Box::pin(self.image_extras(&image, reader, extras)).await?;
                        }
                    }
                    CellRef::Effective(from, seq) => {
                        // The version of the row on `from` as of `seq`.
                        let Some(version) =
                            self.version_at_or_before(stored, row, &from, seq).await?
                        else {
                            continue;
                        };
                        let Some(image) = self
                            .input_version((stored, row, &from), version, reader, extras)
                            .await?
                        else {
                            continue;
                        };
                        if !Box::pin(self.image_extras(&image, reader, extras)).await? {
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
        reader: Reader<'_>,
    ) -> Result<MergeExtras, Error> {
        let mut extras = MergeExtras::default();
        let merges = self.merge_table()?;
        // The commit's own merge rows are system writes at its seq.
        let mine = self
            .images_where(&merges.stored, false, "_clock = ?1", &[&(seq as i64)])
            .await?;
        let cell = |image: &Image, name: &str| {
            image
                .cells
                .iter()
                .find(|(cell, _)| cell == merges.stored_name(name))
                .map(|(_, cell)| Sql::from(cell))
        };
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
                    &mut extras,
                )
                .await?;
            }
            targets.insert((stored, row, key));
        }
        // The rows it wrote, as of the commit: their annotations, whether
        // they ship or the writer installs its own image.
        for (stored, row, key) in targets {
            if let Some(image) = self.version_image(&stored, row, &key, Pos::at(seq)).await? {
                self.image_extras(&image, reader, &mut extras).await?;
            }
        }
        Ok(extras)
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
