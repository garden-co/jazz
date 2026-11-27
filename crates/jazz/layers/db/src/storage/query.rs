//! The provider consumes the cursor inside the cached host-table read.
use super::*;
use crate::host::{HostPair, HostTable};

pub(super) struct PrefixRead<'a> {
    sql: &'a str,
    prefix: &'a [u8],
}

impl Storage {
    pub(crate) async fn read_host_prefix(
        &self,
        table: HostTable,
        prefix: &[u8],
    ) -> SqlResult<Vec<HostPair>> {
        let sql = format!(
            "SELECT k, v FROM {} WHERE k >= ?1 ORDER BY k",
            table.sql_name()
        );
        let read = PrefixRead { sql: &sql, prefix };
        self.provider.read_prefix(read).await
    }
}

impl PrefixRead<'_> {
    #[cfg(feature = "sqlite")]
    pub(super) async fn native(&self, conn: &rusqlite::Connection) -> SqlResult<Vec<HostPair>> {
        let mut stmt = conn.prepare_cached(self.sql)?;
        bind_native(&mut stmt, [self.prefix])?;
        self.collect(&mut stmt.raw_query()).await
    }

    pub(super) async fn hosted<B: Backend>(
        &self,
        backend: &B,
        interrupted: &AtomicBool,
    ) -> SqlResult<Vec<HostPair>> {
        let params = [Value::Blob(self.prefix.to_vec())];
        let cursor = checked_command(interrupted, backend.query(self.sql, &params)).await?;
        self.collect(&mut HostedRows::new(cursor, interrupted))
            .await
    }

    async fn collect(&self, rows: &mut impl QueryRows) -> SqlResult<Vec<HostPair>> {
        let mut pairs = Vec::new();
        while let Some(row) = rows.next_row().await? {
            let pair: HostPair = (row.get(0)?, row.get(1)?);
            if !pair.0.starts_with(self.prefix) {
                break;
            }
            pairs.push(pair);
        }
        Ok(pairs)
    }
}

pub(super) trait QueryRows {
    async fn next_row(&mut self) -> SqlResult<Option<Row<'_>>>;
}

#[cfg(feature = "sqlite")]
impl QueryRows for rusqlite::Rows<'_> {
    async fn next_row(&mut self) -> SqlResult<Option<Row<'_>>> {
        Ok(self.next()?.map(Row::Native))
    }
}

pub(super) struct HostedRows<'a, C> {
    cursor: C,
    interrupted: &'a AtomicBool,
    columns: Vec<String>,
}

impl<'a, C: Cursor> HostedRows<'a, C> {
    fn new(cursor: C, interrupted: &'a AtomicBool) -> Self {
        let columns = cursor.columns().to_vec();
        Self {
            cursor,
            interrupted,
            columns,
        }
    }
}

impl<C: Cursor> QueryRows for HostedRows<'_, C> {
    async fn next_row(&mut self) -> SqlResult<Option<Row<'_>>> {
        Ok(checked_command(self.interrupted, self.cursor.next())
            .await?
            .map(|cells| Row::Managed {
                cells,
                columns: &self.columns,
            }))
    }
}

impl ManagedStatement<'_> {
    pub(super) fn bind(&mut self, params: impl IntoIterator<Item: ToSql>) {
        self.bindings.clear();
        self.bindings
            .extend(params.into_iter().map(|p| Value::from(p.as_cell())));
    }

    pub(super) async fn rows(&self) -> SqlResult<ManagedRows<'_>> {
        let cursor = checked_command(
            self.interrupted,
            self.backend.query(&self.sql, &self.bindings),
        )
        .await?;
        Ok(ManagedRows(HostedRows::new(cursor, self.interrupted)))
    }
}
