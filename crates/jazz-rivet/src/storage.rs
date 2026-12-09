//! Jazz's managed SQLite interface over the actor's transaction-scoped SQL API.
use jazz::storage::{Cursor, SqlError, SqlResult, TransactionBody, Value, backend_error};
use jazz::{
    db::Error,
    storage::{SqlConnection, host::HostScopes},
};
use rivetkit::{BindParam, ColumnValue, SqliteDb, SqliteTransaction};
use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::runtime::Handle;

#[derive(Clone)]
pub(crate) struct ActorSql {
    db: SqliteDb,
    runtime: Handle,
    transaction: Option<SqliteTransaction>,
    depth: usize,
    failed: Arc<AtomicBool>,
    stop: Arc<dyn Fn(String) + Send + Sync>,
}

/// The stack of the thread that polls an actor's `Db`. That thread polls the
/// whole `Db` future and, through [`Connection`], Rivet's SQLite futures. In
/// debug builds the `Db`'s sync path alone takes about 1.75 MiB, and the
/// storage test about 2.1 MiB in all, more than a default 2 MiB thread
/// (release builds: about 220 KiB). Only touched pages are committed.
pub const DB_THREAD_STACK: usize = 8 * 1024 * 1024;

fn error(cause: impl std::fmt::Display) -> SqlError {
    backend_error(1, cause.to_string())
}

pub(crate) struct Connection {
    scopes: HostScopes<ActorSql>,
}

impl ActorSql {
    pub fn new(
        db: SqliteDb,
        runtime: Handle,
        stop: impl Fn(String) + Send + Sync + 'static,
    ) -> Self {
        Self {
            db,
            runtime,
            transaction: None,
            depth: 0,
            failed: Arc::default(),
            stop: Arc::new(stop),
        }
    }

    pub fn connect(&self) -> Connection {
        Connection {
            scopes: HostScopes::new(self.clone()),
        }
    }

    // Jazz polls on its store thread. Rivet schedules I/O on the actor runtime.
    fn run<'a, T>(
        &'a self,
        future: impl Future<Output = rivetkit::prelude::Result<T>> + 'a,
    ) -> impl Future<Output = SqlResult<T>> + 'a {
        // Box before constructing the adapter future. Otherwise its initial state
        // still embeds the Rivet future in every enclosing Jazz operation.
        let mut future = Box::pin(future);
        async move {
            if self.failed.load(Ordering::Acquire) {
                return Err(error("Rivet transaction failed; reopen the actor database"));
            }
            std::future::poll_fn(|cx| {
                let _entered = self.runtime.enter();
                future.as_mut().poll(cx)
            })
            .await
            .map_err(|cause| {
                let cause = error(cause);
                if self.transaction.is_some() {
                    self.transaction_error(cause)
                } else {
                    cause
                }
            })
        }
    }

    // Rivet does not expose SQLite autocommit state after a statement failure.
    // Resume from durable state before admitting any further Jazz operations.
    fn transaction_error(&self, cause: SqlError) -> SqlError {
        if !self.failed.swap(true, Ordering::AcqRel) {
            (self.stop)(format!("Jazz transaction failed: {cause}"));
        }
        cause
    }

    async fn scalar(&self, sql: &str) -> SqlResult<i64> {
        let mut rows = self.query(sql, &[]).await?;
        match rows.next().await? {
            Some([Value::Integer(n)]) => Ok(*n),
            _ => Err(error("expected one SQLite integer")),
        }
    }
}

fn bind(params: &[Value]) -> SqlResult<Option<Vec<BindParam>>> {
    params
        .iter()
        .map(|value| {
            Ok(match value {
                Value::Null => BindParam::Null,
                Value::Integer(v) => BindParam::Integer(*v),
                Value::Real(v) => BindParam::Float(*v),
                Value::Text(v) => BindParam::Text(std::str::from_utf8(v).map_err(error)?.into()),
                Value::Blob(v) => BindParam::Blob(v.clone()),
            })
        })
        .collect::<SqlResult<Vec<_>>>()
        .map(Some)
}

pub struct Rows {
    columns: Vec<String>,
    rows: std::vec::IntoIter<Vec<ColumnValue>>,
    current: Vec<Value>,
}

impl Cursor for Rows {
    fn columns(&self) -> &[String] {
        &self.columns
    }
    async fn next(&mut self) -> SqlResult<Option<&[Value]>> {
        let Some(row) = self.rows.next() else {
            return Ok(None);
        };
        self.current.clear();
        self.current.extend(row.into_iter().map(|v| match v {
            ColumnValue::Null => Value::Null,
            ColumnValue::Integer(v) => Value::Integer(v),
            ColumnValue::Float(v) => Value::Real(v),
            ColumnValue::Text(v) => Value::Text(v.into_bytes()),
            ColumnValue::Blob(v) => Value::Blob(v),
        }));
        Ok(Some(&self.current))
    }
}

impl SqlConnection for Connection {
    jazz::storage::host_sql_handles!(scopes, ActorSql, Rows);
    async fn query<'a>(stmt: &'a mut Self::Stmt<'_>) -> SqlResult<Self::Rows<'a>> {
        stmt.query(ActorSql::query).await
    }
    async fn execute(stmt: &mut Self::Stmt<'_>) -> SqlResult<usize> {
        stmt.execute(async |conn, sql, params| {
            let params = bind(params)?;
            let changes = match &conn.transaction {
                Some(tx) => conn.run(tx.execute(sql, params)).await?.changes,
                None => conn.run(conn.db.run(sql, params)).await?.changes,
            };
            usize::try_from(changes).map_err(error)
        })
        .await
    }
    async fn execute_batch(&self, sql: &str) -> SqlResult<()> {
        self.scopes
            .command(async |conn| {
                match &conn.transaction {
                    Some(tx) => conn.run(tx.exec(sql)).await?,
                    None => conn.run(conn.db.exec(sql)).await?,
                };
                Ok(())
            })
            .await
    }
    async fn transaction(
        &self,
        name: &str,
        bind_root: bool,
        body: impl AsyncFnOnce(Option<Self>) -> bool,
    ) -> Result<(), Error> {
        self.scopes
            .transaction(
                name,
                bind_root,
                async |scopes| body(Some(Self { scopes })).await,
                ActorSql::transaction,
            )
            .await
    }
    async fn last_insert_rowid(&self) -> SqlResult<i64> {
        self.scopes
            .command(async |conn| conn.scalar("SELECT last_insert_rowid()").await)
            .await
    }
    async fn total_changes(&self) -> SqlResult<u64> {
        self.scopes
            .command(async |conn| {
                conn.scalar("SELECT total_changes()")
                    .await?
                    .try_into()
                    .map_err(error)
            })
            .await
    }
    fn max_parameters(&self) -> SqlResult<usize> {
        Ok(999)
    }
}
impl ActorSql {
    async fn query(&self, sql: &str, params: &[Value]) -> SqlResult<Rows> {
        let sql = sql.trim().trim_end_matches(';');
        let upper = sql
            .split_whitespace()
            .next()
            .unwrap_or("")
            .to_ascii_uppercase();
        match upper.as_str() {
            "SELECT" | "WITH" => {}
            // Read-only schema pragmas: a table's columns, and whether a
            // table or index exists (`jazz_db::schema_objects`).
            "PRAGMA"
                if {
                    let lower = sql.to_ascii_lowercase();
                    [
                        "pragma table_info(",
                        "pragma main.table_list(",
                        "pragma main.index_info(",
                        "pragma main.index_list(",
                    ]
                    .iter()
                    .any(|prefix| lower.starts_with(prefix))
                } || sql.eq_ignore_ascii_case("PRAGMA schema_version") => {}
            _ => {
                return Err(error(format!(
                    "Reading {upper} statements is not supported in Rivet storage yet"
                )));
            }
        };
        let args = bind(params)?;
        let result = match &self.transaction {
            Some(tx) => self.run(tx.execute(sql, args)).await?.into_query_result(),
            None => self.run(self.db.query(sql, args)).await?,
        };
        Ok(Rows {
            columns: result.columns,
            rows: result.rows.into_iter(),
            current: Vec::new(),
        })
    }

    async fn transaction(&self, body: TransactionBody<'_, Self>) -> SqlResult<()> {
        let outer = self.transaction.is_none();
        let name = format!("jazz_scope_{}", self.depth);
        let tx = match &self.transaction {
            Some(tx) => {
                self.run(tx.exec(format!("SAVEPOINT {name}"))).await?;
                tx.clone()
            }
            None => self.run(self.db.begin_transaction(None)).await?,
        };
        let mut guard = Rollback {
            tx: Some(tx.clone()),
            runtime: self.runtime.clone(),
        };
        let keep = body(Arc::new(Self {
            transaction: Some(tx.clone()),
            depth: self.depth + 1,
            ..self.clone()
        }))
        .await;
        if outer {
            if keep {
                self.run(tx.commit())
                    .await
                    .map_err(|cause| self.transaction_error(cause))?;
            } else {
                self.run(tx.rollback())
                    .await
                    .map_err(|cause| self.transaction_error(cause))?;
            }
        } else {
            if !keep {
                self.run(tx.exec(format!("ROLLBACK TO {name}"))).await?;
            }
            self.run(tx.exec(format!("RELEASE {name}"))).await?;
        }
        guard.tx = None;
        Ok(())
    }
}

// Cancellation or panic aborts the whole Rivet lease, including nested work.
struct Rollback {
    tx: Option<SqliteTransaction>,
    runtime: Handle,
}
impl Drop for Rollback {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            self.runtime.spawn(async move {
                let _ = tx.rollback().await;
            });
        }
    }
}

#[cfg(test)]
mod tests;
