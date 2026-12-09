//! Connection operations shared by Jazz stores.
use super::*;

impl<C: SqlConnection> Storage<C> {
    pub(crate) fn configure_for_db(&self) -> Result<(), Error> {
        self.provider
            .configure_for_db()
            .map_err(crate::values::storage)
    }

    /// Keep a savepoint open across calls, for staged transaction writes.
    pub(crate) fn begin_savepoint(&self, name: &str) -> Result<(), Error> {
        self.provider.begin_savepoint(name)?;
        crate::values::open_tag_undo(self.key);
        Ok(())
    }

    pub(crate) fn end_savepoint(&self, name: &str, keep: bool) -> Result<(), Error> {
        let result = self.provider.end_savepoint(name, keep);
        let kept = keep && result.is_ok();
        let all = !kept && self.is_autocommit();
        // A failed RELEASE can leave the savepoint open. Keep its undo log
        // until a retry closes it or SQLite rolls back the entire transaction.
        if result.is_ok() || all {
            crate::values::close_tag_undo(self.key, kept, all);
        }
        if !keep {
            crate::values::note_rollback(self.key);
        }
        result
    }

    /// Run statements with no parameters and no results.
    pub async fn execute_batch(&self, sql: &str) -> SqlResult<()> {
        crate::master::note_sql(self.key, sql);
        self.provider.execute_batch(sql).await
    }

    pub(crate) async fn execute_schema_script(&self, sql: &str) -> SqlResult<()> {
        crate::master::note_sql(self.key, sql);
        self.provider.execute_schema_script(sql).await
    }

    /// How a kept copy of this store's schema objects can tell it is out
    /// of date ([`SchemaStamp`]).
    pub(crate) fn schema_stamp(&self) -> SchemaStamp {
        self.provider.schema_stamp()
    }

    /// Whether no transaction or scope is open.
    pub fn is_autocommit(&self) -> bool {
        self.provider.is_autocommit()
    }

    /// The rowid of the last row inserted.
    pub async fn last_insert_rowid(&self) -> SqlResult<i64> {
        self.provider.last_insert_rowid().await
    }

    /// How many rows all statements so far changed.
    pub async fn total_changes(&self) -> SqlResult<u64> {
        self.provider.total_changes().await
    }

    /// The most `?` parameters a statement may bind.
    pub fn max_parameters(&self) -> SqlResult<usize> {
        self.provider.max_parameters()
    }

    /// Run `hook` as each outermost transaction (or scope) commits; `true`
    /// turns the commit into a rollback.
    pub fn commit_hook(
        &self,
        hook: Option<impl FnMut() -> bool + Send + 'static>,
    ) -> SqlResult<()> {
        self.provider.commit_hook(hook.map(|h| Box::new(h) as _))
    }

    /// Run `hook` as each outermost transaction (or scope) rolls back,
    /// including SQLite's own rollbacks after an error.
    pub fn rollback_hook(&self, hook: Option<impl FnMut() + Send + 'static>) -> SqlResult<()> {
        self.provider.rollback_hook(hook.map(|h| Box::new(h) as _))
    }
}
