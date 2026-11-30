use super::*;
use crate::host::{HostPair, HostTable};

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
        let mut statement = self.prepare(&sql, true)?;
        let mut rows = statement.query([prefix]).await?;
        let mut pairs = Vec::new();
        while let Some(row) = rows.next().await? {
            let pair: HostPair = (row.get(0)?, row.get(1)?);
            if !pair.0.starts_with(prefix) {
                break;
            }
            pairs.push(pair);
        }
        Ok(pairs)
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
        Ok(ManagedRows {
            columns: cursor.columns().to_vec(),
            cursor,
            interrupted: self.interrupted,
        })
    }
}
