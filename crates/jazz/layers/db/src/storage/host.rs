//! SQL execution and scoped connections for a host-managed database.
use super::*;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};

const SQLITE_CONSTRAINT_COMMITHOOK: i32 = 531;

/// A host cursor and its column names, borrowed by each row it yields.
pub struct HostRows<'a, C> {
    cursor: C,
    interrupted: &'a AtomicBool,
    columns: Vec<String>,
}

/// A statement executed by the host with its bound parameter values.
pub struct HostStatement<'a, B> {
    backend: Arc<B>,
    interrupted: &'a AtomicBool,
    sql: String,
    bindings: Vec<Value>,
}

/// A managed store's commit and rollback hooks, and how deep its scopes are
/// nested: the hooks run as the outermost scope ends, as SQLite's do as a
/// transaction ends.
#[derive(Default)]
struct Hooks {
    depth: usize,
    commit: Option<Box<dyn FnMut() -> bool + Send>>,
    rollback: Option<Box<dyn FnMut() + Send>>,
}

// Dropping an in-flight host command can leave Jazz's in-memory bookkeeping
// ahead of the transaction that the host rolls back. All handles of this open
// store must refuse further SQL until Jazz reconstructs that state on reopen.
async fn checked_command<T>(
    interrupted: &AtomicBool,
    command: impl Future<Output = SqlResult<T>>,
) -> SqlResult<T> {
    if interrupted.load(Ordering::Acquire) {
        return Err(backend_error(
            SQLITE_ABORT,
            "SQL operation interrupted; reopen the database".into(),
        ));
    }
    struct InFlight<'a>(Option<&'a AtomicBool>);
    impl Drop for InFlight<'_> {
        fn drop(&mut self) {
            if let Some(interrupted) = self.0 {
                interrupted.store(true, Ordering::Release);
            }
        }
    }
    let mut command = std::pin::pin!(command);
    let mut guard = InFlight(None);
    std::future::poll_fn(|cx| {
        guard.0 = None;
        let result = command.as_mut().poll(cx);
        if result.is_pending() {
            guard.0 = Some(interrupted);
        }
        result
    })
    .await
}

/// Per-open scope state shared with the host's scoped handles and chunk reader.
pub struct HostScopes<B> {
    backend: ScopedHandle<B>,
    interrupted: Arc<AtomicBool>,
    hooks: Arc<Mutex<Hooks>>,
}

struct ScopedHandle<B>(Arc<B>);

// A Db owns its Storage for its entire lifetime. While polling a Jazz operation
// inside a host transaction, statements issued through that owner (including its
// chunk reader) must use the transaction connection. Restore the binding before
// returning Pending, so a different future polled on the thread cannot inherit it.
thread_local! {
    static TRANSACTION_CONNECTIONS: std::cell::RefCell<Vec<(usize, std::rc::Rc<dyn std::any::Any>)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

impl<B: 'static> ScopedHandle<B> {
    fn key(&self) -> usize {
        Arc::as_ptr(&self.0) as *const () as usize
    }

    fn current(&self) -> Arc<B> {
        TRANSACTION_CONNECTIONS.with_borrow(|connections| {
            connections
                .iter()
                .rev()
                .find(|(key, _)| *key == self.key())
                .map_or_else(
                    || self.0.clone(),
                    |(_, backend)| {
                        // A root allocation identifies both the store and its concrete backend type.
                        backend
                            .downcast_ref::<Arc<B>>()
                            .expect("transaction backend type")
                            .clone()
                    },
                )
        })
    }

    async fn with_transaction<T>(&self, backend: &Arc<B>, future: impl Future<Output = T>) -> T {
        let scoped: std::rc::Rc<dyn std::any::Any> = std::rc::Rc::new(backend.clone());
        let mut future = std::pin::pin!(future);
        std::future::poll_fn(|cx| {
            struct Restore;
            impl Drop for Restore {
                fn drop(&mut self) {
                    TRANSACTION_CONNECTIONS.with_borrow_mut(|connections| {
                        connections.pop();
                    });
                }
            }
            TRANSACTION_CONNECTIONS.with_borrow_mut(|connections| {
                connections.push((self.key(), scoped.clone()));
            });
            let _restore = Restore;
            future.as_mut().poll(cx)
        })
        .await
    }
}

impl<B: 'static> HostScopes<B> {
    pub fn new(backend: B) -> Self {
        Self {
            backend: ScopedHandle(Arc::new(backend)),
            interrupted: Arc::default(),
            hooks: Arc::default(),
        }
    }

    /// Run a scoped host transaction. Only the outermost scope fires hooks.
    pub async fn transaction(
        &self,
        name: &str,
        bind_root: bool,
        body: impl AsyncFnOnce(Self) -> bool,
        run: impl for<'a> AsyncFnOnce(&'a B, TransactionBody<'a, B>) -> SqlResult<()>,
    ) -> Result<(), Error> {
        let outer = {
            let mut hooks = self.hooks.lock().expect("hooks");
            hooks.depth += 1;
            hooks.depth == 1
        };
        // A body that panics (a native host may catch it) still leaves the
        // scope: its depth goes back and, at the outermost scope, the
        // rollback hook runs (the backend rolled it back), so the store is
        // neither left open nor its chunk cache pinned.
        struct Leave<'a> {
            hooks: &'a Mutex<Hooks>,
            outer: bool,
            unwinding: bool,
        }
        impl Drop for Leave<'_> {
            fn drop(&mut self) {
                let Ok(mut hooks) = self.hooks.lock() else {
                    return;
                };
                hooks.depth -= 1;
                if self.unwinding
                    && self.outer
                    && let Some(hook) = hooks.rollback.as_mut()
                {
                    hook();
                }
            }
        }
        let mut leave = Leave {
            hooks: &self.hooks,
            outer,
            unwinding: true,
        };
        let mut keep = false;
        let mut vetoed = false;
        let (kept, veto) = (&mut keep, &mut vetoed);
        let connection = self.backend.current();
        let result = checked_command(
            &self.interrupted,
            run(
                &connection,
                Box::new(move |backend| {
                    Box::pin(async move {
                        let work = body(Self {
                            backend: ScopedHandle(backend.clone()),
                            interrupted: self.interrupted.clone(),
                            hooks: self.hooks.clone(),
                        });
                        *kept = if bind_root {
                            self.backend.with_transaction(&backend, work).await
                        } else {
                            work.await
                        };
                        if *kept && outer {
                            let mut hooks = self.hooks.lock().expect("hooks");
                            *veto = hooks.commit.as_mut().is_some_and(|hook| hook());
                            *kept = !*veto;
                        }
                        *kept
                    })
                }),
            ),
        )
        .await;
        leave.unwinding = false;
        drop(leave);
        let mut hooks = self.hooks.lock().expect("hooks");
        if outer
            && (!keep || result.is_err())
            && let Some(hook) = hooks.rollback.as_mut()
        {
            hook();
        }
        result.map_err(crate::values::storage)?;
        if vetoed {
            return Err(crate::values::storage(backend_error(
                SQLITE_CONSTRAINT_COMMITHOOK,
                format!("scope `{name}` was rolled back by the commit hook"),
            )));
        }
        Ok(())
    }
}

pub fn unsupported_savepoint(name: &str) -> Error {
    Error::new(
        crate::options::ErrorCode::Query,
        format!(
            "keeping a transaction open between calls (savepoint `{name}`) is not supported on \
             managed storage (Durable Objects) yet: a core there only accepts finished transactions"
        ),
    )
}

impl<B: 'static> HostScopes<B> {
    pub fn prepare(&self, sql: &str) -> HostStatement<'_, B> {
        HostStatement {
            backend: self.backend.current(),
            sql: sql.to_owned(),
            bindings: Vec::new(),
            interrupted: &self.interrupted,
        }
    }

    pub async fn command<T>(&self, run: impl AsyncFnOnce(&B) -> SqlResult<T>) -> SqlResult<T> {
        checked_command(&self.interrupted, run(&self.backend.current())).await
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn parameter_limit(&self, limit: impl FnOnce(&B) -> usize) -> usize {
        limit(&self.backend.current())
    }

    pub fn reader(&self) -> Self {
        Self {
            backend: ScopedHandle(self.backend.0.clone()),
            interrupted: self.interrupted.clone(),
            hooks: Arc::default(),
        }
    }
    pub fn is_autocommit(&self) -> bool {
        self.hooks.lock().expect("hooks").depth == 0
    }

    pub fn commit_hook(&self, hook: Option<Box<dyn FnMut() -> bool + Send>>) -> SqlResult<()> {
        self.hooks.lock().expect("hooks").commit = hook;
        Ok(())
    }

    pub fn rollback_hook(&self, hook: Option<Box<dyn FnMut() + Send>>) -> SqlResult<()> {
        self.hooks.lock().expect("hooks").rollback = hook;
        Ok(())
    }
}

impl<B> HostStatement<'_, B> {
    pub fn bind(&mut self, values: impl IntoIterator<Item: ToSql>) {
        self.bindings.clear();
        self.bindings
            .extend(values.into_iter().map(|v| Value::from(v.as_cell())));
    }

    pub async fn execute(
        &self,
        run: impl AsyncFnOnce(&B, &str, &[Value]) -> SqlResult<usize>,
    ) -> SqlResult<usize> {
        checked_command(
            self.interrupted,
            run(&self.backend, &self.sql, &self.bindings),
        )
        .await
    }

    pub async fn query<C: Cursor>(
        &self,
        run: impl AsyncFnOnce(&B, &str, &[Value]) -> SqlResult<C>,
    ) -> SqlResult<HostRows<'_, C>> {
        let cursor = checked_command(
            self.interrupted,
            run(&self.backend, &self.sql, &self.bindings),
        )
        .await?;
        Ok(HostRows {
            columns: cursor.columns().to_vec(),
            cursor,
            interrupted: self.interrupted,
        })
    }
}

pub type HostRow<'a> = (&'a [Value], &'a [String]);

impl<C: Cursor> HostRows<'_, C> {
    pub async fn next(&mut self) -> SqlResult<Option<HostRow<'_>>> {
        Ok(checked_command(self.interrupted, self.cursor.next())
            .await?
            .map(|cells| (cells, self.columns.as_slice())))
    }
}
pub fn column_name<'a>(row: &'a HostRow<'_>, index: usize) -> SqlResult<&'a str> {
    row.1
        .get(index)
        .map(String::as_str)
        .ok_or(SqlError::InvalidColumnIndex(index))
}
pub fn cell<'a>(row: &'a HostRow<'_>, index: usize) -> SqlResult<Cell<'a>> {
    row.0
        .get(index)
        .map(Value::as_value_ref)
        .ok_or(SqlError::InvalidColumnIndex(index))
}

/// Use the shared bound statement, cursor, hooks and savepoint behavior for a
/// connection with a `HostScopes` field. SQL execution and transactions are
/// implemented by the concrete driver.
#[macro_export]
macro_rules! host_sql_handles {
    ($scopes:ident, $raw:ty, $rows:ty) => {
        type Stmt<'a> = $crate::storage::host::HostStatement<'a, $raw>;
        type Rows<'a> = $crate::storage::host::HostRows<'a, $rows>;
        type Row<'a> = $crate::storage::host::HostRow<'a>;
        fn prepare(
            &self,
            sql: &str,
            _cache: bool,
        ) -> $crate::storage::SqlResult<$crate::storage::Statement<'_, Self>> {
            Ok($crate::storage::Statement::new(self.$scopes.prepare(sql)))
        }
        fn bind(
            stmt: &mut Self::Stmt<'_>,
            values: impl IntoIterator<Item: $crate::storage::ToSql>,
        ) -> $crate::storage::SqlResult<()> {
            stmt.bind(values);
            Ok(())
        }
        async fn next<'a>(
            rows: &'a mut Self::Rows<'_>,
        ) -> $crate::storage::SqlResult<Option<Self::Row<'a>>> {
            rows.next().await
        }
        fn cell<'a>(
            row: &'a $crate::storage::host::HostRow<'_>,
            index: usize,
        ) -> $crate::storage::SqlResult<$crate::storage::Cell<'a>> {
            $crate::storage::host::cell(row, index)
        }
        fn column_name<'a>(
            row: &'a $crate::storage::host::HostRow<'_>,
            index: usize,
        ) -> $crate::storage::SqlResult<&'a str> {
            $crate::storage::host::column_name(row, index)
        }
        fn column_count(row: &$crate::storage::host::HostRow<'_>) -> usize {
            row.1.len()
        }
        fn begin_savepoint(&self, name: &str) -> Result<(), $crate::db::Error> {
            Err($crate::storage::host::unsupported_savepoint(name))
        }
        fn end_savepoint(&self, name: &str, _keep: bool) -> Result<(), $crate::db::Error> {
            Err($crate::storage::host::unsupported_savepoint(name))
        }
        fn shared_reader(&self) -> Option<Self> {
            Some(Self {
                $scopes: self.$scopes.reader(),
            })
        }
        fn schema_stamp(&self) -> $crate::storage::SchemaStamp {
            $crate::storage::SchemaStamp::Process
        }
        fn is_autocommit(&self) -> bool {
            self.$scopes.is_autocommit()
        }
        fn commit_hook(
            &self,
            hook: Option<Box<dyn FnMut() -> bool + Send>>,
        ) -> $crate::storage::SqlResult<()> {
            self.$scopes.commit_hook(hook)
        }
        fn rollback_hook(
            &self,
            hook: Option<Box<dyn FnMut() + Send>>,
        ) -> $crate::storage::SqlResult<()> {
            self.$scopes.rollback_hook(hook)
        }
    };
}
/// Give a test SQL fixture the driver's normal binding, scope and cursor behavior.
#[cfg(any(test, feature = "testing"))]
#[macro_export]
macro_rules! test_host_connection {
    ($vis:vis $driver:ident, $raw:ident, $rows:ty) => {
        $vis struct $driver {
            scopes: $crate::storage::host::HostScopes<$raw>,
        }
        impl $raw {
            $vis fn connect(self) -> $driver {
                $driver {
                    scopes: $crate::storage::host::HostScopes::new(self),
                }
            }
        }

        impl $crate::storage::SqlConnection for $driver {

            $crate::storage::host_sql_handles!(scopes, $raw, $rows);
            async fn query<'a>(
                stmt: &'a mut Self::Stmt<'_>,
            ) -> $crate::storage::SqlResult<Self::Rows<'a>> {
                stmt.query($raw::query).await
            }
            async fn execute(stmt: &mut Self::Stmt<'_>) -> $crate::storage::SqlResult<usize> {
                stmt.execute($raw::execute).await
            }
            async fn execute_batch(&self, sql: &str) -> $crate::storage::SqlResult<()> {
                self.scopes
                    .command(async |c| c.execute_script(sql).await)
                    .await
            }
            async fn transaction(
                &self,
                name: &str,
                bind_root: bool,
                body: impl AsyncFnOnce(Option<Self>) -> bool,
            ) -> Result<(), $crate::db::Error> {
                self.scopes
                    .transaction(
                        name,
                        bind_root,
                        async |scopes| body(Some(Self { scopes })).await,
                        $raw::transaction,
                    )
                    .await
            }
            async fn last_insert_rowid(&self) -> $crate::storage::SqlResult<i64> {
                self.scopes.command($raw::last_insert_rowid).await
            }
            async fn total_changes(&self) -> $crate::storage::SqlResult<u64> {
                self.scopes.command($raw::total_changes).await
            }
            fn max_parameters(&self) -> $crate::storage::SqlResult<usize> {
                Ok(self.scopes.parameter_limit($raw::max_parameters))
            }
        }
    };
}
