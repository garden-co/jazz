//! Connection operations shared by native SQLite and host-managed storage.
//! Dispatch once per operation. Statements and their cursors have their own lifetimes.

use super::*;
use crate::host::HostPair;
#[cfg(feature = "sqlite")]
use futures::future::ready;
use futures::future::{Either, LocalBoxFuture, Ready};
use query::PrefixRead;

type CommitHook = Box<dyn FnMut() -> bool + Send>;
type RollbackHook = Box<dyn FnMut() + Send>;
type Command<'a, T> = Either<Ready<SqlResult<T>>, LocalBoxFuture<'a, SqlResult<T>>>;

#[async_trait::async_trait(?Send)]
pub(super) trait ScopeBody {
    async fn run(&mut self, storage: &Storage) -> bool;
}

pub(super) struct Scope<F, T> {
    pub callback: Option<F>,
    pub result: Option<T>,
}

#[async_trait::async_trait(?Send)]
impl<F: AsyncFnOnce(&Storage) -> Scoped<T>, T> ScopeBody for Scope<F, T> {
    async fn run(&mut self, storage: &Storage) -> bool {
        let outcome = self.callback.take().expect("scope called twice")(storage).await;
        let (value, keep) = match outcome {
            Scoped::Keep(value) => (value, true),
            Scoped::Undo(value) => (value, false),
        };
        self.result = Some(value);
        keep
    }
}

#[async_trait::async_trait(?Send)]
pub(super) trait Provider: Send {
    fn prepare(&self, sql: &str, cached: bool) -> SqlResult<Statement<'_>>;
    async fn transaction(
        &self,
        storage: &Storage,
        name: &str,
        bind_root: bool,
        body: &mut dyn ScopeBody,
    ) -> Result<(), Error>;
    async fn read_prefix(&self, read: PrefixRead<'_>) -> SqlResult<Vec<HostPair>>;
    fn execute_batch<'a>(&'a self, sql: &'a str) -> Command<'a, ()>;
    fn execute_schema_script<'a>(&'a self, sql: &'a str) -> Command<'a, ()> {
        self.execute_batch(sql)
    }
    fn last_insert_rowid(&self) -> Command<'_, i64>;
    fn total_changes(&self) -> Command<'_, u64>;
    fn max_parameters(&self) -> SqlResult<usize>;
    fn is_autocommit(&self) -> bool;
    fn busy_timeout(&self, timeout: std::time::Duration) -> SqlResult<()>;
    fn set_prepared_statement_cache_capacity(&self, capacity: usize);
    fn commit_hook(&self, hook: Option<CommitHook>) -> SqlResult<()>;
    fn rollback_hook(&self, hook: Option<RollbackHook>) -> SqlResult<()>;
    fn shared_reader(&self) -> Option<Storage>;
    fn configure_for_db(&self) -> SqlResult<()> {
        Ok(())
    }
    fn begin_savepoint(&self, _store: &Storage, name: &str) -> Result<(), Error> {
        Err(unsupported_savepoint(name))
    }
    fn end_savepoint(&self, _store: &Storage, name: &str, _keep: bool) -> Result<(), Error> {
        Err(unsupported_savepoint(name))
    }
}

fn unsupported_savepoint(name: &str) -> Error {
    Error::new(
        crate::options::ErrorCode::Query,
        format!(
            "keeping a transaction open between calls (savepoint `{name}`) is not supported on \
             managed storage (Durable Objects) yet: a core there only accepts finished transactions"
        ),
    )
}

impl Storage {
    pub(crate) fn configure_for_db(&self) -> Result<(), Error> {
        self.provider
            .configure_for_db()
            .map_err(crate::values::storage)
    }

    /// Keep a savepoint open across calls, for staged transaction writes.
    pub(crate) fn begin_savepoint(&self, name: &str) -> Result<(), Error> {
        self.provider.begin_savepoint(self, name)
    }

    pub(crate) fn end_savepoint(&self, name: &str, keep: bool) -> Result<(), Error> {
        self.provider.end_savepoint(self, name, keep)
    }

    /// Run statements with no parameters and no results.
    pub async fn execute_batch(&self, sql: &str) -> SqlResult<()> {
        self.provider.execute_batch(sql).await
    }

    pub(crate) async fn execute_schema_script(&self, sql: &str) -> SqlResult<()> {
        self.provider.execute_schema_script(sql).await
    }

    /// Whether no transaction or scope is open.
    pub fn is_autocommit(&self) -> bool {
        self.provider.is_autocommit()
    }

    /// How long a statement waits for another connection's lock (native
    /// only: a managed store has no other connection).
    pub fn busy_timeout(&self, timeout: std::time::Duration) -> SqlResult<()> {
        self.provider.busy_timeout(timeout)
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

    /// How many prepared statements the cache keeps (native only).
    pub fn set_prepared_statement_cache_capacity(&self, capacity: usize) {
        self.provider
            .set_prepared_statement_cache_capacity(capacity)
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

// Keep each prepare within SQLite's statement length limit even for a large schema.
#[cfg(feature = "sqlite")]
pub(super) fn for_each_statement(
    script: &str,
    mut run: impl FnMut(&str) -> SqlResult<()>,
) -> SqlResult<()> {
    let mut start = 0;
    for (end, _) in script.match_indices(';') {
        let statement = &script[start..=end];
        let text = std::ffi::CString::new(statement).map_err(|_| rusqlite::Error::InvalidQuery)?;
        // SAFETY: SQLite only reads this NUL-terminated string. A semicolon inside
        // a trigger body or a literal does not complete the statement.
        if unsafe { rusqlite::ffi::sqlite3_complete(text.as_ptr()) } != 0 {
            run(statement)?;
            start = end + 1;
        }
    }
    let rest = &script[start..];
    if !rest.trim().is_empty() {
        run(rest)?;
    }
    Ok(())
}

#[cfg(feature = "sqlite")]
#[async_trait::async_trait(?Send)]
impl Provider for rusqlite::Connection {
    fn prepare(&self, sql: &str, cached: bool) -> SqlResult<Statement<'_>> {
        if cached {
            Ok(Statement::Native(self.prepare_cached(sql)?))
        } else {
            Ok(Statement::Uncached(rusqlite::Connection::prepare(
                self, sql,
            )?))
        }
    }
    fn shared_reader(&self) -> Option<Storage> {
        None
    }
    fn configure_for_db(&self) -> SqlResult<()> {
        // Rebinding LIMIT would otherwise expire the cached read and replan it.
        self.set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG,
            true,
        )?;
        #[cfg(feature = "durable-object-limits")]
        crate::durable_object_limits::apply(self);
        #[cfg(feature = "sql-trace")]
        crate::sql_trace::install(self);
        Ok(())
    }

    fn begin_savepoint(&self, store: &Storage, name: &str) -> Result<(), Error> {
        self.execute_batch(&format!("SAVEPOINT {name}"))
            .map_err(crate::values::storage)?;
        crate::values::open_tag_undo(store);
        Ok(())
    }

    fn end_savepoint(&self, store: &Storage, name: &str, keep: bool) -> Result<(), Error> {
        let sql = if keep {
            format!("RELEASE {name}")
        } else {
            format!("ROLLBACK TO {name}; RELEASE {name}")
        };
        match self.execute_batch(&sql) {
            Ok(()) => {
                crate::values::close_tag_undo(store, keep, false);
                if !keep {
                    crate::values::note_rollback(store.key());
                }
                Ok(())
            }
            Err(error) => {
                // In autocommit mode SQLite already rolled everything back;
                // otherwise the savepoint is still open (a busy RELEASE, say),
                // and so is its log.
                if self.is_autocommit() {
                    crate::values::close_tag_undo(store, false, true);
                }
                // The `ROLLBACK TO` may have run before its `RELEASE` failed:
                // counting one too many only drops a cache entry.
                if !keep {
                    crate::values::note_rollback(store.key());
                }
                if !keep && self.is_autocommit() {
                    Ok(())
                } else {
                    Err(crate::values::storage(error))
                }
            }
        }
    }

    async fn read_prefix(&self, read: PrefixRead<'_>) -> SqlResult<Vec<HostPair>> {
        read.native(self).await
    }
    async fn transaction(
        &self,
        storage: &Storage,
        name: &str,
        _bind_root: bool,
        body: &mut dyn ScopeBody,
    ) -> Result<(), Error> {
        self.begin_savepoint(storage, name)?;
        struct NativeScope<'a> {
            conn: &'a Storage,
            name: &'a str,
            open: bool,
        }
        impl Drop for NativeScope<'_> {
            fn drop(&mut self) {
                if self.open {
                    let _ = self.conn.end_savepoint(self.name, false);
                }
            }
        }
        let mut scope = NativeScope {
            conn: storage,
            name,
            open: true,
        };
        let keep = body.run(storage).await;
        self.end_savepoint(storage, name, keep)?;
        scope.open = false;
        Ok(())
    }
    fn execute_batch<'a>(&'a self, sql: &'a str) -> Command<'a, ()> {
        Either::Left(ready(
            rusqlite::Connection::execute_batch(self, sql).map_err(Into::into),
        ))
    }

    fn execute_schema_script<'a>(&'a self, sql: &'a str) -> Command<'a, ()> {
        Either::Left(ready(for_each_statement(sql, |statement| {
            self.execute_batch(statement).map_err(Into::into)
        })))
    }

    fn is_autocommit(&self) -> bool {
        self.is_autocommit()
    }

    fn busy_timeout(&self, timeout: std::time::Duration) -> SqlResult<()> {
        self.busy_timeout(timeout).map_err(Into::into)
    }

    fn last_insert_rowid(&self) -> Command<'_, i64> {
        Either::Left(ready(Ok(self.last_insert_rowid())))
    }

    fn total_changes(&self) -> Command<'_, u64> {
        Either::Left(ready(Ok(self.total_changes())))
    }

    fn max_parameters(&self) -> SqlResult<usize> {
        self.limit(rusqlite::limits::Limit::SQLITE_LIMIT_VARIABLE_NUMBER)
            .map(|n| n as usize)
            .map_err(Into::into)
    }

    fn set_prepared_statement_cache_capacity(&self, capacity: usize) {
        self.set_prepared_statement_cache_capacity(capacity);
    }

    fn commit_hook(&self, hook: Option<CommitHook>) -> SqlResult<()> {
        self.commit_hook(hook).map_err(Into::into)
    }

    fn rollback_hook(&self, hook: Option<RollbackHook>) -> SqlResult<()> {
        self.rollback_hook(hook).map_err(Into::into)
    }
}

#[async_trait::async_trait(?Send)]
impl<B: Backend> Provider for Managed<B> {
    fn prepare(&self, sql: &str, _cached: bool) -> SqlResult<Statement<'_>> {
        Ok(Statement::Managed(ManagedStatement {
            sql: sql.to_owned(),
            bindings: Vec::new(),
            backend: self.backend.current(),
            interrupted: &self.interrupted,
        }))
    }
    fn shared_reader(&self) -> Option<Storage> {
        Some(Storage::new(Managed {
            backend: SharedBackend(self.backend.0.clone()),
            interrupted: self.interrupted.clone(),
            hooks: Arc::default(),
        }))
    }
    async fn read_prefix(&self, read: PrefixRead<'_>) -> SqlResult<Vec<HostPair>> {
        read.hosted(&*self.backend.current(), &self.interrupted)
            .await
    }
    async fn transaction(
        &self,
        storage: &Storage,
        name: &str,
        bind_root: bool,
        body: &mut dyn ScopeBody,
    ) -> Result<(), Error> {
        crate::values::open_tag_undo(storage);
        // Closes the scope's tag-undo log as undone if the body
        // panics (the backend rolled it back).
        struct Undo<'a>(Option<&'a Storage>);
        impl Drop for Undo<'_> {
            fn drop(&mut self) {
                if let Some(storage) = self.0 {
                    crate::values::close_tag_undo(storage, false, false);
                    crate::values::note_rollback(storage.key());
                }
            }
        }
        let mut undo = Undo(Some(storage));
        let mut chose_keep = false;
        let decision = &mut chose_keep;
        let scoped = self
            .scope(Box::new(move |backend| {
                Box::pin(async move {
                    let tx = Storage {
                        key: storage.key,
                        provider: Box::new(Managed {
                            backend: SharedBackend(backend.clone()),
                            interrupted: self.interrupted.clone(),
                            hooks: self.hooks.clone(),
                        }),
                    };
                    let work = body.run(&tx);
                    let keep = if bind_root {
                        self.backend.with_transaction(&backend, work).await
                    } else {
                        work.await
                    };
                    *decision = keep;
                    keep
                })
            }))
            .await;
        undo.0 = None;
        let kept = matches!(scoped, Ok(true));
        crate::values::close_tag_undo(storage, kept, false);
        if !kept {
            crate::values::note_rollback(storage.key());
        }
        scoped.map_err(crate::values::storage)?;
        // The commit hook vetoed it: as on native SQLite, where the
        // commit then fails.
        if chose_keep && !kept {
            return Err(crate::values::storage(backend_error(
                SQLITE_CONSTRAINT_COMMITHOOK,
                format!("scope `{name}` was rolled back by the commit hook"),
            )));
        }
        Ok(())
    }
    fn execute_batch<'a>(&'a self, sql: &'a str) -> Command<'a, ()> {
        Either::Right(Box::pin(async move {
            checked_command(
                &self.interrupted,
                self.backend.current().execute_script(sql),
            )
            .await
        }))
    }

    fn is_autocommit(&self) -> bool {
        self.hooks.lock().expect("hooks").depth == 0
    }

    fn busy_timeout(&self, _timeout: std::time::Duration) -> SqlResult<()> {
        Ok(())
    }

    fn last_insert_rowid(&self) -> Command<'_, i64> {
        Either::Right(Box::pin(async move {
            checked_command(
                &self.interrupted,
                self.backend.current().last_insert_rowid(),
            )
            .await
        }))
    }

    fn total_changes(&self) -> Command<'_, u64> {
        Either::Right(Box::pin(async move {
            checked_command(&self.interrupted, self.backend.current().total_changes()).await
        }))
    }

    fn max_parameters(&self) -> SqlResult<usize> {
        Ok(self.backend.current().max_parameters())
    }

    fn set_prepared_statement_cache_capacity(&self, _capacity: usize) {}

    fn commit_hook(&self, hook: Option<CommitHook>) -> SqlResult<()> {
        self.hooks.lock().expect("hooks").commit = hook;
        Ok(())
    }

    fn rollback_hook(&self, hook: Option<RollbackHook>) -> SqlResult<()> {
        self.hooks.lock().expect("hooks").rollback = hook;
        Ok(())
    }
}
