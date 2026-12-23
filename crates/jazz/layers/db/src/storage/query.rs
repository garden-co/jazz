use super::*;
use crate::host::{HostPair, HostTable};

impl<C: SqlConnection> Storage<C> {
    pub(crate) async fn host_table_exists(&self, table: HostTable) -> SqlResult<bool> {
        table_exists(&self.provider, &table.sql_name()).await
    }

    pub(crate) async fn read_host_prefix(
        &self,
        table: HostTable,
        prefix: &[u8],
    ) -> SqlResult<Vec<HostPair>> {
        let name = table.sql_name();
        if !table_exists(&self.provider, &name).await? {
            return Ok(Vec::new());
        }
        let sql = format!("SELECT k, v FROM {name} WHERE k >= ?1 ORDER BY k");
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

async fn table_exists(conn: &impl SqlConnection, name: &str) -> SqlResult<bool> {
    let mut statement = conn.prepare(
        "SELECT count(*) > 0 FROM sqlite_master WHERE type = 'table' AND name = ?1",
        true,
    )?;
    statement.query_row([name], |row| row.get(0)).await
}
