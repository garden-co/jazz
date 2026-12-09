//! Driver contract for a single SQLite-like connection.
use super::*;

/// Implements the SQL primitives used by [`Storage`]. Statement, cursor and row
/// handles borrow their owner. A driver can bind borrowed cells and stream rows
/// without allocating a trait object for either.
/// What tells a kept copy of a connection's schema objects (`sqlite_master`)
/// that it is out of date.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaStamp {
    /// SQLite's `schema_version`, which every schema change on any
    /// connection to the file moves (and a rollback moves back).
    Version(i64),
    /// Every connection to this database is in this process and changes
    /// its schema only through [`Storage`] (a Durable Object's or an
    /// actor's own SQL), which notes each change.
    Process,
    /// Neither: nothing is kept, and each question reads `sqlite_master`.
    Unknown,
}

#[allow(async_fn_in_trait)]
pub trait SqlConnection: Sized + 'static {
    /// Run the body once in an atomic scope. Supply a scoped connection when the host
    /// replaces the current one. With `bind_root`, operations on the original connection
    /// during each poll of the body must also reach the transaction. A cancelled or
    /// panicking body must roll back. A rejected commit must return an error.
    async fn transaction(
        &self,
        name: &str,
        bind_root: bool,
        body: impl AsyncFnOnce(Option<Self>) -> bool,
    ) -> Result<(), Error>;
    async fn execute_batch(&self, sql: &str) -> SqlResult<()>;
    async fn execute_schema_script(&self, sql: &str) -> SqlResult<()> {
        self.execute_batch(sql).await
    }
    async fn last_insert_rowid(&self) -> SqlResult<i64>;
    async fn total_changes(&self) -> SqlResult<u64>;
    fn max_parameters(&self) -> SqlResult<usize>;
    fn is_autocommit(&self) -> bool;
    fn commit_hook(&self, hook: Option<Box<dyn FnMut() -> bool + Send>>) -> SqlResult<()>;
    fn rollback_hook(&self, hook: Option<Box<dyn FnMut() + Send>>) -> SqlResult<()>;
    fn shared_reader(&self) -> Option<Self>;
    /// How a copy of this connection's schema objects, kept between calls,
    /// can tell that the schema changed ([`SchemaStamp`]). By default it
    /// can't, and nothing is kept.
    fn schema_stamp(&self) -> SchemaStamp {
        SchemaStamp::Unknown
    }
    fn configure_for_db(&self) -> SqlResult<()> {
        Ok(())
    }
    fn begin_savepoint(&self, name: &str) -> Result<(), Error>;
    fn end_savepoint(&self, name: &str, keep: bool) -> Result<(), Error>;
    type Stmt<'a>;
    type Rows<'a>;
    type Row<'a>;

    fn prepare(&self, sql: &str, cache: bool) -> SqlResult<Statement<'_, Self>>;
    fn bind(stmt: &mut Self::Stmt<'_>, values: impl IntoIterator<Item: ToSql>) -> SqlResult<()>;
    fn column_count(row: &Self::Row<'_>) -> usize;
    async fn execute(stmt: &mut Self::Stmt<'_>) -> SqlResult<usize>;
    fn reset_status(_stmt: &Self::Stmt<'_>, _status: StatementStatus) -> i32 {
        0
    }
    async fn query<'a>(stmt: &'a mut Self::Stmt<'_>) -> SqlResult<Self::Rows<'a>>;
    async fn next<'a>(rows: &'a mut Self::Rows<'_>) -> SqlResult<Option<Self::Row<'a>>>;
    fn cell<'a>(row: &'a Self::Row<'_>, index: usize) -> SqlResult<Cell<'a>>;
    fn column_name<'a>(row: &'a Self::Row<'_>, index: usize) -> SqlResult<&'a str>;
}
