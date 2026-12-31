//! The store's SQL owner: one connection and its transactions together.
//!
//! [`Storage<C>`](Storage) owns the common SQL helpers and the in-memory undo
//! log for a transaction. [`SqlConnection`] supplies the statements, cursors,
//! borrowed cells and transaction mechanism. Rusqlite implements it directly.
//! Host drivers can share statement binding and transaction bookkeeping.

use crate::options::Error;
use std::sync::Arc;

pub use crate::values::Sql as Value;
mod cell;
mod connection;
pub mod host;
pub use crate::host_sql_handles;
#[cfg(any(test, feature = "testing"))]
pub use crate::test_host_connection;

#[cfg(feature = "sqlite")]
mod native;
mod query;
mod sql_connection;
pub use cell::{Cell, CellError, FromCell, ToSql};
pub use sql_connection::SqlConnection;
#[cfg(feature = "sqlite")]
pub type DefaultConnection = rusqlite::Connection;
mod error;
pub use error::{OptionalExtension, SqlError, SqlResult};

// SQLite result codes are part of the managed backend contract too.
const SQLITE_ABORT: i32 = 4;
pub(crate) const SQLITE_INTERRUPT: i32 = 9;

#[derive(Clone, Copy)]
pub enum StatementStatus {
    FullscanStep,
    Sort,
    VmStep,
    RePrepare,
}

/// The backend supplied to the body is the transaction connection. A host
/// may supply a different connection for each nested scope.
pub type TransactionBody<'a, B> =
    Box<dyn FnOnce(Arc<B>) -> futures::future::LocalBoxFuture<'a, bool> + 'a>;

/// Execute a transaction on a host with a synchronous transaction callback.
/// An unexpected suspension refuses the transaction before control returns to the host.
pub fn transaction_sync<B: 'static>(
    backend: Arc<B>,
    body: TransactionBody<'_, B>,
    run: impl FnOnce(&mut dyn FnMut() -> bool) -> SqlResult<()>,
) -> SqlResult<()> {
    use futures::FutureExt;
    let mut body = Some(body);
    let mut completed = false;
    run(&mut || {
        let result =
            body.take().expect("transaction body called twice")(backend.clone()).now_or_never();
        completed = result.is_some();
        result.unwrap_or(false)
    })?;
    if completed {
        Ok(())
    } else {
        Err(backend_error(
            SQLITE_ABORT,
            "synchronous transaction body did not complete".into(),
        ))
    }
}

/// A query's rows, one at a time. A host must not materialize an
/// unbounded result set to implement it.
#[allow(async_fn_in_trait)]
pub trait Cursor {
    /// The next row's cells, or `None` past the last.
    async fn next(&mut self) -> SqlResult<Option<&[Value]>>;
    /// The result's column names.
    fn columns(&self) -> &[String];
}

/// One SQL owner, whose only transactions are callback scopes.
pub struct Storage<
    #[cfg(feature = "sqlite")] C = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] C,
> {
    provider: C,
    key: usize,
}

impl<C> Storage<C> {
    /// Keep the concrete connection type throughout statement execution.
    pub fn from_connection(provider: C) -> Self {
        static KEYS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(1);
        Self {
            provider,
            key: KEYS.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        }
    }
}

#[cfg(feature = "sqlite")]
impl Storage {
    /// Own a native SQLite connection.
    #[cfg(feature = "sqlite")]
    pub fn native(conn: rusqlite::Connection) -> Self {
        Self::from_connection(conn)
    }

    /// The SQLite connection itself.
    #[cfg(all(feature = "read-pool", not(target_arch = "wasm32")))]
    pub(crate) fn native_connection(&self) -> &rusqlite::Connection {
        &self.provider
    }
}

impl<C: SqlConnection> Storage<C> {
    /// Whether this handle was opened read-only (see
    /// [`SqlConnection::is_read_only`]).
    pub(crate) fn is_read_only(&self) -> bool {
        self.provider.is_read_only()
    }

    /// A second handle on a managed store's backend, for the chunk cache to
    /// read what it lacks: a Durable Object has one connection, which the
    /// cache shares (no hooks of its own; it sees the owner's open scope,
    /// whose writes the cache already holds pinned). `None` on native
    /// storage, where a file store opens its own read-only connection.
    pub(crate) fn shared_reader(&self) -> Option<Self> {
        self.provider.shared_reader().map(Storage::from_connection)
    }

    pub(crate) async fn db_scope<T>(
        &self,
        name: &str,
        body: impl AsyncFnOnce() -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.run_scope(name, true, async |_| match body().await {
            Ok(value) => Scoped::Keep(Ok(value)),
            Err(error) => Scoped::Undo(Err(error)),
        })
        .await?
    }

    pub(crate) async fn db_scope_then<T>(
        &self,
        name: &str,
        body: impl AsyncFnOnce() -> Scoped<T>,
    ) -> Result<T, Error> {
        self.run_scope(name, true, async |_| body().await).await
    }

    /// Run `f` atomically: what it wrote is kept if it returns `Ok`, and
    /// undone if it returns `Err`. Scopes nest; an inner scope's writes
    /// commit with the outermost one. `name` labels the scope (on native
    /// SQLite, its savepoint).
    ///
    /// Run SQL through the storage supplied to `f`. An asynchronous host can
    /// suspend during the transaction. A synchronous host rolls back if `f` yields.
    pub async fn scope<T>(
        &self,
        name: &str,
        f: impl AsyncFnOnce(&Self) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.scope_then(name, async |storage| match f(storage).await {
            Ok(value) => Scoped::Keep(Ok(value)),
            Err(error) => Scoped::Undo(Err(error)),
        })
        .await?
    }

    /// Run `f` atomically, keeping or undoing what it wrote as it decides
    /// ([`Scoped`]), and return its value either way: for a dry run (undo
    /// always) or a unit whose failure carries more than an [`Error`].
    /// `Err` only when the scope itself cannot open or close.
    pub(crate) async fn scope_then<T>(
        &self,
        name: &str,
        f: impl AsyncFnOnce(&Self) -> Scoped<T>,
    ) -> Result<T, Error> {
        self.run_scope(name, false, f).await
    }

    async fn run_scope<T>(
        &self,
        name: &str,
        bind_root: bool,
        f: impl AsyncFnOnce(&Self) -> Scoped<T>,
    ) -> Result<T, Error> {
        // Open the log once the database has actually entered the scope. The
        // transaction future is dropped before this guard on cancellation or panic.
        struct Undo<'a, C: SqlConnection> {
            store: &'a Storage<C>,
            open: bool,
        }
        impl<C: SqlConnection> Drop for Undo<'_, C> {
            fn drop(&mut self) {
                if self.open {
                    crate::values::close_tag_undo(
                        self.store.key,
                        false,
                        self.store.is_autocommit(),
                    );
                    crate::values::note_rollback(self.store.key);
                }
            }
        }
        let mut undo = Undo {
            store: self,
            open: false,
        };
        let mut result = None;
        // A scope can enclose an entire Jazz operation, including nested scopes.
        // Erase its future here to bound the size of the database operation's future.
        let transaction: futures::future::LocalBoxFuture<'_, _> =
            Box::pin(self.provider.transaction(name, bind_root, async |scoped| {
                crate::values::open_tag_undo(self.key);
                undo.open = true;
                let scoped = scoped.map(|provider| Storage {
                    provider,
                    key: self.key,
                });
                let outcome = f(scoped.as_ref().unwrap_or(self)).await;
                let keep = matches!(outcome, Scoped::Keep(_));
                result = Some(outcome);
                keep
            }));
        transaction.await?;
        match result.expect("a scope's body ran") {
            Scoped::Keep(value) => {
                crate::values::close_tag_undo(self.key, true, false);
                undo.open = false;
                Ok(value)
            }
            Scoped::Undo(value) => Ok(value),
        }
    }
}

/// The SQL surface jazz-db runs its statements through, with rusqlite's
/// method names.
#[cfg(feature = "sqlite")]
impl Storage {
    /// Open a private in-memory database.
    #[cfg(feature = "sqlite")]
    pub fn open_in_memory() -> SqlResult<Self> {
        rusqlite::Connection::open_in_memory()
            .map(Self::native)
            .map_err(Into::into)
    }

    /// Open (creating) the database file at `path`.
    #[cfg(feature = "sqlite")]
    pub fn open(path: impl AsRef<std::path::Path>) -> SqlResult<Self> {
        rusqlite::Connection::open(path)
            .map(Self::native)
            .map_err(Into::into)
    }

    /// Open a separate reader on the writer's file and VFS.
    #[cfg(feature = "sqlite")]
    pub(crate) fn open_read_only(path: &std::path::Path, vfs: Option<&str>) -> SqlResult<Self> {
        let flags =
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
        match vfs {
            Some(vfs) => Self::open_with_flags_and_vfs(path, flags, vfs),
            None => Self::open_with_flags(path, flags),
        }
    }

    /// Open `path` with `flags`.
    #[cfg(feature = "sqlite")]
    pub(crate) fn open_with_flags(
        path: impl AsRef<std::path::Path>,
        flags: rusqlite::OpenFlags,
    ) -> SqlResult<Self> {
        rusqlite::Connection::open_with_flags(path, flags)
            .map(Self::native)
            .map_err(Into::into)
    }

    /// Open `path` with `flags` on the SQLite VFS named `vfs`.
    #[cfg(feature = "sqlite")]
    pub(crate) fn open_with_flags_and_vfs(
        path: impl AsRef<std::path::Path>,
        flags: rusqlite::OpenFlags,
        vfs: &str,
    ) -> SqlResult<Self> {
        rusqlite::Connection::open_with_flags_and_vfs(path, flags, vfs)
            .map(Self::native)
            .map_err(Into::into)
    }
}
impl<C> Storage<C> {
    /// Identifies this store among the open ones, for state kept beside it
    /// (a scope's tag-undo log, its rollback count).
    pub(crate) fn key(&self) -> usize {
        self.key
    }
}

impl<C: SqlConnection> Storage<C> {
    /// Prepare SQL, allowing the connection to cache the statement when requested.
    pub fn prepare(&self, sql: &str, cache: bool) -> SqlResult<Statement<'_, C>> {
        #[cfg(any(test, feature = "testing"))]
        crate::values::refuse_deferred_tables(self.key, sql);
        #[cfg(any(test, feature = "testing"))]
        crate::db::note_statement_for_test(sql);
        self.provider.prepare(sql, cache)
    }

    /// Run one statement; how many rows it changed.
    /// Uncached on native SQLite, as rusqlite's own `execute`: one-off
    /// statements (DDL, PRAGMAs) stay out of the statement cache.
    pub async fn execute<P: Params>(&self, sql: &str, params: P) -> SqlResult<usize> {
        self.prepare(sql, false)?.execute(params).await
    }

    /// Run a query expected to return a row; `f` reads the first.
    pub async fn query_row<T, P: Params>(
        &self,
        sql: &str,
        params: P,
        f: impl FnOnce(&Row<'_, C>) -> SqlResult<T>,
    ) -> SqlResult<T> {
        // Uncached on native SQLite, as rusqlite's own `query_row`.
        self.prepare(sql, false)?.query_row(params, f).await
    }
}

impl<C: SqlConnection> Storage<C> {
    pub(crate) async fn cached_row<T, P, F>(&self, sql: &str, params: P, f: F) -> SqlResult<T>
    where
        P: Params,
        F: FnOnce(&Row<'_, C>) -> SqlResult<T>,
    {
        self.prepare(sql, true)?.query_row(params, f).await
    }
}

/// Parameters a [`Statement`] binds, in order.
pub trait Params {
    /// Bind them to `statement`.
    fn bind<C: SqlConnection>(self, statement: &mut Statement<'_, C>) -> SqlResult<()>;
}

impl Params for [&dyn ToSql; 0] {
    fn bind<C: SqlConnection>(self, statement: &mut Statement<'_, C>) -> SqlResult<()> {
        C::bind(&mut statement.0, self)
    }
}

macro_rules! array_params {
    ($($n:literal),*) => {$(
        impl<T: ToSql> Params for [T; $n] {
            fn bind<C: SqlConnection>(self, statement: &mut Statement<'_, C>) -> SqlResult<()> {
                C::bind(&mut statement.0, self.iter())
            }
        }
    )*};
}
array_params!(
    1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26,
    27, 28, 29, 30, 31, 32
);

impl<T: ToSql> Params for &[T] {
    fn bind<C: SqlConnection>(self, statement: &mut Statement<'_, C>) -> SqlResult<()> {
        C::bind(&mut statement.0, self.iter())
    }
}

/// Parameters from an iterator (`params_from_iter`).
pub struct ParamsFromIter<I>(I);

/// Bind each item of `iter`, in order.
pub(crate) fn params_from_iter<I: IntoIterator>(iter: I) -> ParamsFromIter<I> {
    ParamsFromIter(iter)
}

impl<I: IntoIterator> Params for ParamsFromIter<I>
where
    I::Item: ToSql,
{
    fn bind<C: SqlConnection>(self, statement: &mut Statement<'_, C>) -> SqlResult<()> {
        C::bind(&mut statement.0, self.0)
    }
}

pub use crate::params;

/// A prepared statement.
pub struct Statement<
    'a,
    #[cfg(feature = "sqlite")] C: SqlConnection = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] C: SqlConnection,
>(C::Stmt<'a>);

impl<'a, C: SqlConnection> Statement<'a, C> {
    /// Wrap a driver's prepared handle.
    pub fn new(handle: C::Stmt<'a>) -> Self {
        Self(handle)
    }

    /// Run it with `params`; how many rows it changed.
    pub async fn execute<P: Params>(&mut self, params: P) -> SqlResult<usize> {
        params.bind(self)?;
        C::execute(&mut self.0).await
    }

    /// Run it with `params`; its rows.
    pub async fn query<P: Params>(&mut self, params: P) -> SqlResult<Rows<'_, C>> {
        params.bind(self)?;
        C::query(&mut self.0).await.map(Rows)
    }

    /// Run it with `params`; `f` reads the first row.
    pub async fn query_row<T, P: Params>(
        &mut self,
        params: P,
        f: impl FnOnce(&Row<'_, C>) -> SqlResult<T>,
    ) -> SqlResult<T> {
        let mut rows = self.query(params).await?;
        let row = rows.next().await?.ok_or(SqlError::QueryReturnedNoRows)?;
        f(&row)
    }

    /// Run it with `params`; each row mapped by `f`.
    pub async fn query_map<T, P: Params, F: FnMut(&Row<'_, C>) -> SqlResult<T>>(
        &mut self,
        params: P,
        f: F,
    ) -> SqlResult<MappedRows<'_, F, C>> {
        Ok(MappedRows {
            rows: self.query(params).await?,
            f,
        })
    }

    /// Whether it returns a row with `params`.
    pub(crate) async fn exists<P: Params>(&mut self, params: P) -> SqlResult<bool> {
        Ok(self.query(params).await?.next().await?.is_some())
    }

    /// Read and reset a SQLite VM counter. Managed storage returns zero.
    pub(crate) fn reset_status(&self, _status: StatementStatus) -> i32 {
        C::reset_status(&self.0, _status)
    }
}

/// A lending query cursor.
pub struct Rows<
    'a,
    #[cfg(feature = "sqlite")] C: SqlConnection = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] C: SqlConnection,
>(C::Rows<'a>);

impl<C: SqlConnection> Rows<'_, C> {
    #[allow(clippy::should_implement_trait)]
    pub async fn next(&mut self) -> SqlResult<Option<Row<'_, C>>> {
        Ok(C::next(&mut self.0).await?.map(Row))
    }
}

/// Rows mapped by a function ([`Statement::query_map`]).
pub struct MappedRows<
    'a,
    F,
    #[cfg(feature = "sqlite")] C: SqlConnection = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] C: SqlConnection,
> {
    rows: Rows<'a, C>,
    f: F,
}

impl<T, C: SqlConnection, F: FnMut(&Row<'_, C>) -> SqlResult<T>> MappedRows<'_, F, C> {
    pub(crate) async fn next(&mut self) -> Option<SqlResult<T>> {
        self.rows
            .next()
            .await
            .transpose()
            .map(|row| row.and_then(|row| (self.f)(&row)))
    }

    pub async fn collect<A: Default + Extend<T>>(mut self) -> SqlResult<A> {
        let mut out = A::default();
        while let Some(item) = self.next().await {
            out.extend(std::iter::once(item?));
        }
        Ok(out)
    }
}

/// One row of a query's result.
pub struct Row<
    'a,
    #[cfg(feature = "sqlite")] C: SqlConnection = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] C: SqlConnection,
>(C::Row<'a>);

impl<C: SqlConnection> Row<'_, C> {
    #[inline]
    pub fn get<I: ColumnIndex, T: FromCell>(&self, index: I) -> SqlResult<T> {
        let index = index.index(self)?;
        T::from_cell(self.get_ref(index)?).map_err(|reason| SqlError::InvalidColumnType {
            index,
            name: self.column_name(index).unwrap_or("").into(),
            reason,
        })
    }
    pub(crate) fn get_ref(&self, index: usize) -> SqlResult<Cell<'_>> {
        C::cell(&self.0, index)
    }
    pub(crate) fn column_count(&self) -> usize {
        C::column_count(&self.0)
    }
    pub(crate) fn column_name(&self, index: usize) -> SqlResult<&str> {
        C::column_name(&self.0, index)
    }
}

/// A column, by position or name.
pub trait ColumnIndex {
    /// Its position in `row`.
    fn index<C: SqlConnection>(self, row: &Row<'_, C>) -> SqlResult<usize>;
}

impl ColumnIndex for usize {
    fn index<C: SqlConnection>(self, _: &Row<'_, C>) -> SqlResult<usize> {
        Ok(self)
    }
}

impl ColumnIndex for &str {
    fn index<C: SqlConnection>(self, row: &Row<'_, C>) -> SqlResult<usize> {
        (0..row.column_count())
            .find(|&i| {
                row.column_name(i)
                    .is_ok_and(|n| n.eq_ignore_ascii_case(self))
            })
            .ok_or_else(|| SqlError::InvalidColumnName(self.into()))
    }
}

/// A host's SQL error, as a SQLite error with `code`.
pub fn backend_error(code: i32, message: String) -> SqlError {
    SqlError::Backend {
        code: Some(code),
        message,
    }
}

/// How a storage scope finishes its writes.
pub(crate) enum Scoped<T> {
    /// Keep it (committed with the outermost scope).
    Keep(T),
    /// Undo it.
    Undo(T),
}

#[cfg(feature = "sqlite")]
impl From<rusqlite::Connection> for Storage {
    fn from(conn: rusqlite::Connection) -> Self {
        Self::native(conn)
    }
}

/// What a Durable Object's SQL bridge refuses, checked the same way by
/// the bridge (jazz-wasm) and its emulation: transaction control in SQL
/// text (`BEGIN`, `SAVEPOINT`, …: scopes are `transactionSync`), named
/// parameters (`:name`, `@name`, `$name`), and reading the rows of a
/// data-modifying statement (`… RETURNING`). `reading`: the statement's
/// rows are read. Integers cross the bridge exactly over their whole
/// 64-bit range (as decimal text where a JavaScript number cannot hold
/// them), so they are not refused.
pub fn durable_object_refusal(sql: &str, reading: bool) -> SqlResult<()> {
    let first = sql
        .split(|c: char| c.is_whitespace() || c == ';')
        .find(|word| !word.is_empty())
        .unwrap_or("")
        .to_ascii_uppercase();
    let refuse = |what: String| {
        Err(backend_error(
            1,
            format!("{what} is not supported by Durable Object storage"),
        ))
    };
    if matches!(
        first.as_str(),
        "BEGIN" | "COMMIT" | "END" | "ROLLBACK" | "SAVEPOINT" | "RELEASE"
    ) {
        return refuse(format!("transaction control in SQL ({first})"));
    }
    if reading && matches!(first.as_str(), "INSERT" | "UPDATE" | "DELETE" | "REPLACE") {
        return refuse("reading a data-modifying statement's rows".to_owned());
    }
    // Parameter tokens outside strings, quoted identifiers and comments.
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            quote @ (b'\'' | b'"' | b'`') => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == quote {
                        if bytes.get(i + 1) == Some(&quote) {
                            i += 1;
                        } else {
                            break;
                        }
                    }
                    i += 1;
                }
            }
            b'[' => {
                while i < bytes.len() && bytes[i] != b']' {
                    i += 1;
                }
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i += 1;
            }
            b':' | b'@' | b'$'
                if bytes
                    .get(i + 1)
                    .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_') =>
            {
                return refuse("a named SQL parameter".to_owned());
            }
            _ => {}
        }
        i += 1;
    }
    Ok(())
}

/// Managed storage over a native connection, for tests: the engine sees
/// the same owner a Durable Object host gives it, so it takes the managed
/// paths (callback scopes only, nothing open between calls) while SQLite
/// itself stays native. It refuses what the Durable Object bridge refuses
/// ([`durable_object_refusal`]).
/// Unlike the bridge, whose cursor is lazy, it reads each result out before
/// returning it; the engine may run more SQL while it walks rows either way.
#[cfg(any(test, feature = "testing"))]
pub mod managed_emulation {
    use super::{Cursor, SqlResult, Value};
    use std::sync::{Arc, Mutex};

    /// A Durable Object's SQL, emulated. Clones share one database, as a
    /// Durable Object's successive instances share its storage: open a
    /// new [`super::Storage`] over a clone to "restart" it.
    #[derive(Clone)]
    pub struct EmulatedObjectSql {
        conn: Arc<Mutex<rusqlite::Connection>>,
        depth: Arc<Mutex<usize>>,
    }

    pub struct Materialized {
        columns: Vec<String>,
        rows: std::vec::IntoIter<Vec<Value>>,
        current: Vec<Value>,
    }

    impl Cursor for Materialized {
        async fn next(&mut self) -> SqlResult<Option<&[Value]>> {
            Ok(match self.rows.next() {
                Some(row) => {
                    self.current = row;
                    Some(&self.current)
                }
                None => None,
            })
        }

        fn columns(&self) -> &[String] {
            &self.columns
        }
    }

    impl EmulatedObjectSql {
        /// A fresh in-memory database.
        #[cfg(feature = "sqlite")]
        pub fn open_in_memory() -> SqlResult<Self> {
            let conn = rusqlite::Connection::open_in_memory()?;
            #[cfg(feature = "durable-object-limits")]
            crate::durable_object_limits::apply(&conn);
            Ok(Self {
                conn: Arc::new(Mutex::new(conn)),
                depth: Arc::default(),
            })
        }
    }

    crate::test_host_connection!(pub EmulatedConnection, EmulatedObjectSql, Materialized);

    impl EmulatedObjectSql {
        pub async fn query(&self, sql: &str, parameters: &[Value]) -> SqlResult<Materialized> {
            super::durable_object_refusal(sql, true)?;
            let conn = self.conn.lock().expect("connection");
            let mut statement = conn.prepare_cached(sql)?;
            let columns: Vec<String> = statement
                .column_names()
                .into_iter()
                .map(str::to_owned)
                .collect();
            let n = columns.len();
            let mut rows = statement.query(rusqlite::params_from_iter(parameters.iter()))?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                let mut cells = Vec::with_capacity(n);
                for i in 0..n {
                    let cell = Value::from(super::Cell::from(row.get_ref(i)?));
                    cells.push(cell);
                }
                out.push(cells);
            }
            Ok(Materialized {
                columns,
                rows: out.into_iter(),
                current: Vec::new(),
            })
        }

        async fn execute(&self, sql: &str, parameters: &[Value]) -> SqlResult<usize> {
            super::durable_object_refusal(sql, false)?;
            let conn = self.conn.lock().expect("connection");
            let mut statement = conn.prepare_cached(sql)?;
            statement
                .execute(rusqlite::params_from_iter(parameters.iter()))
                .map_err(Into::into)
        }

        pub async fn execute_script(&self, script: &str) -> SqlResult<()> {
            super::native::for_each_statement(script, |statement| {
                super::durable_object_refusal(statement, false)?;
                self.conn
                    .lock()
                    .expect("connection")
                    .execute_batch(statement)?;
                Ok(())
            })
        }

        async fn transaction(&self, body: super::TransactionBody<'_, Self>) -> SqlResult<()> {
            super::transaction_sync(Arc::new(self.clone()), body, |body| {
                let name = {
                    let mut depth = self.depth.lock().expect("depth");
                    *depth += 1;
                    format!("do_scope_{depth}")
                };
                let begin = self
                    .conn
                    .lock()
                    .expect("connection")
                    .execute_batch(&format!("SAVEPOINT {name}"));
                if let Err(error) = begin {
                    *self.depth.lock().expect("depth") -= 1;
                    return Err(error.into());
                }
                // As with `transactionSync`, a panic in the body rolls back.
                let keep = std::panic::catch_unwind(std::panic::AssertUnwindSafe(&mut *body));
                let conn = self.conn.lock().expect("connection");
                let end = match keep {
                    Ok(true) => conn.execute_batch(&format!("RELEASE {name}")),
                    _ => conn.execute_batch(&format!("ROLLBACK TO {name}; RELEASE {name}")),
                };
                drop(conn);
                *self.depth.lock().expect("depth") -= 1;
                match keep {
                    Err(panic) => std::panic::resume_unwind(panic),
                    Ok(_) => end.map_err(Into::into),
                }
            })
        }

        async fn last_insert_rowid(&self) -> SqlResult<i64> {
            Ok(self.conn.lock().expect("connection").last_insert_rowid())
        }

        async fn total_changes(&self) -> SqlResult<u64> {
            Ok(self.conn.lock().expect("connection").total_changes())
        }

        fn max_parameters(&self) -> usize {
            100
        }
    }
    #[cfg(test)]
    mod suspending_tests {
        use super::*;
        use crate::catalogue::CatalogueChange;
        use crate::db::{Db, DbConfig, DbIdentity};
        use crate::ids::{AuthorSubject, NodeUuid};
        use crate::protocol::{LensOp, MigrationLens, TableLens};
        use crate::records::Value as Cell;
        use crate::schema::JazzSchema;
        use crate::storage::{Storage, TransactionBody};
        use futures::{executor::block_on, poll};
        use jazz_model::model::public_schema::{
            ColumnType, PolicyExpr, SchemaBuilder, TablePolicies, TableSchemaBuilder,
            Value as PublicValue,
        };
        use std::rc::Rc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::Poll;

        // Each transaction supplies a distinct connection handle. A statement on
        // the root while a nested transaction is active would escape its rollback.
        #[derive(Clone)]
        struct AsyncSql {
            sql: EmulatedObjectSql,
            active: Arc<AtomicUsize>,
            depth: usize,
        }

        impl AsyncSql {
            async fn step(&self) {
                let mut suspended = false;
                std::future::poll_fn(|cx| {
                    if suspended {
                        assert_eq!(self.active.load(Ordering::Relaxed), self.depth);
                        Poll::Ready(())
                    } else {
                        suspended = true;
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                })
                .await
            }
        }

        crate::test_host_connection!(AsyncConnection, AsyncSql, super::Materialized);

        impl AsyncSql {
            async fn query(&self, sql: &str, args: &[Value]) -> SqlResult<super::Materialized> {
                self.step().await;
                self.sql.query(sql, args).await
            }
            async fn execute(&self, sql: &str, args: &[Value]) -> SqlResult<usize> {
                self.step().await;
                self.sql.execute(sql, args).await
            }
            async fn execute_script(&self, sql: &str) -> SqlResult<()> {
                self.step().await;
                self.sql.execute_script(sql).await
            }
            async fn transaction(&self, body: TransactionBody<'_, Self>) -> SqlResult<()> {
                self.step().await;
                let depth = self.depth + 1;
                let name = format!("scope_{depth}");
                self.sql
                    .conn
                    .lock()
                    .unwrap()
                    .execute_batch(&format!("SAVEPOINT {name}"))?;
                self.active.store(depth, Ordering::Relaxed);
                struct Rollback<'a>(&'a AsyncSql, String);
                impl Drop for Rollback<'_> {
                    fn drop(&mut self) {
                        self.0.active.store(self.0.depth, Ordering::Relaxed);
                        self.0
                            .sql
                            .conn
                            .lock()
                            .unwrap()
                            .execute_batch(&self.1)
                            .unwrap();
                    }
                }
                let mut end = Rollback(self, format!("ROLLBACK TO {name}; RELEASE {name}"));
                if body(Arc::new(Self {
                    depth,
                    ..self.clone()
                }))
                .await
                {
                    end.1 = format!("RELEASE {name}");
                }
                Ok(())
            }
            async fn last_insert_rowid(&self) -> SqlResult<i64> {
                self.step().await;
                self.sql.last_insert_rowid().await
            }
            async fn total_changes(&self) -> SqlResult<u64> {
                self.step().await;
                self.sql.total_changes().await
            }
            fn max_parameters(&self) -> usize {
                self.sql.max_parameters()
            }
        }

        fn storage() -> Storage<AsyncConnection> {
            storage_on(&EmulatedObjectSql::open_in_memory().unwrap())
        }

        fn storage_on(sql: &EmulatedObjectSql) -> Storage<AsyncConnection> {
            Storage::from_connection(
                AsyncSql {
                    sql: sql.clone(),
                    active: Arc::default(),
                    depth: 0,
                }
                .connect(),
            )
        }

        async fn open() -> Db<AsyncConnection> {
            let storage = storage();
            let schema = SchemaBuilder::new()
                .table(TableSchemaBuilder::new("notes"))
                .build();
            Db::open_storage(
                DbConfig::new(
                    JazzSchema::new(&schema).unwrap(),
                    DbIdentity {
                        author: AuthorSubject::SYSTEM,
                        node: NodeUuid::from_bytes([1; 16]),
                    },
                ),
                storage,
            )
            .await
            .unwrap()
        }

        /// A lineage that renames a column, adds one, and adds enum
        /// variants, with the lens into each version but the first. Every
        /// version's own policies let rows be read as `read` says.
        fn lineage(read: &PolicyExpr) -> Vec<(JazzSchema, Vec<MigrationLens>)> {
            let states = |names: &[&str]| ColumnType::Enum {
                variants: names.iter().map(|name| (*name).to_owned()).collect(),
            };
            let table = |title: &str, state: &[&str]| {
                TableSchemaBuilder::new("notes")
                    .column(title, ColumnType::Text)
                    .column("state", states(state))
                    .policies(TablePolicies::new().with_select(read.clone()))
            };
            let kind = |table: TableSchemaBuilder| {
                table.column_with_default(
                    "kind",
                    states(&["plain", "rich"]),
                    PublicValue::Text("plain".to_owned()),
                )
            };
            let steps = [
                (table("title", &["open", "done"]), vec![]),
                (
                    table("name", &["open", "done"]),
                    vec![LensOp::RenameColumn {
                        from: "title".to_owned(),
                        to: "name".to_owned(),
                    }],
                ),
                (
                    kind(table("name", &["open", "done"])),
                    vec![LensOp::AddColumn {
                        column: "kind".to_owned(),
                        default: Cell::String("plain".to_owned()),
                    }],
                ),
                (kind(table("name", &["open", "blocked", "done"])), vec![]),
            ];
            let mut before = None;
            steps
                .into_iter()
                .map(|(table, ops)| {
                    let schema =
                        JazzSchema::new(&SchemaBuilder::new().table(table).build()).unwrap();
                    let version = schema.version_id();
                    let lens = before.replace(version).map(|source| {
                        let table = TableLens {
                            source_table: "notes".to_owned(),
                            target_table: "notes".to_owned(),
                            ops,
                        };
                        MigrationLens::new(source, version, vec![table]).unwrap()
                    });
                    (schema, lens.into_iter().collect())
                })
                .collect()
        }

        async fn open_on(sql: &EmulatedObjectSql, schema: &JazzSchema) -> Db<AsyncConnection> {
            let identity = DbIdentity {
                author: AuthorSubject::SYSTEM,
                node: NodeUuid::from_bytes([1; 16]),
            };
            let config = DbConfig::new(schema.clone(), identity);
            Db::open_storage(config, storage_on(sql)).await.unwrap()
        }

        type Compiled = Vec<(crate::ids::SchemaVersionId, Rc<crate::values::Schema>)>;

        /// Compiling any version now gives what `published` holds.
        fn assert_compiles_as(db: &Db<AsyncConnection>, published: &Compiled, when: &str) {
            db.forget_compiled();
            for (version, eager) in published {
                let late = db.governed_schema(*version).expect(when);
                assert_eq!(format!("{late:?}"), format!("{eager:?}"), "{when}");
            }
        }

        /// A server asks for a session's version while a deploy is
        /// suspended partway through admitting another. At every point the
        /// deploy suspends, each published version compiles as it would
        /// have when it was published, and the new one is not served. That
        /// holds whether the deploy then succeeds, fails or is dropped, and
        /// a version compiled meanwhile stays right afterwards.
        ///
        /// White-box on purpose: compiling late from the store's own,
        /// half-changed names reads wrongly only at some of these points.
        ///
        /// ```text
        /// publish v1, v2 ──► deploy v3, v4: step │ step │ ... │ done or undone
        ///                                        └ v1, v2? as published; v3, v4? none
        /// ```
        #[test]
        fn a_version_compiled_while_a_deploy_is_suspended_is_the_published_one() {
            #[derive(Clone, Copy, PartialEq)]
            enum End {
                Succeeds,
                Fails,
                /// After it suspended this many times.
                Dropped(usize),
            }
            block_on(async {
                let mut ends = std::collections::VecDeque::from([End::Fails, End::Succeeds]);
                while let Some(end) = ends.pop_front() {
                    let versions = lineage(&PolicyExpr::True);
                    let sql = EmulatedObjectSql::open_in_memory().unwrap();
                    let db = open_on(&sql, &versions[0].0).await;
                    let (second, lenses) = versions[1].clone();
                    db.admit_schema_with_lenses(second, &lenses).await.unwrap();
                    let published = db.compiled_at_once();
                    assert_eq!(published.len(), 2);

                    let change = CatalogueChange {
                        admit: versions[2..].to_vec(),
                        ..Default::default()
                    };
                    let mut deploy =
                        Box::pin(
                            db.apply_catalogue_checked(change, &[], async |_| match end {
                                End::Fails => Err(crate::options::Error::new(
                                    crate::options::ErrorCode::Schema,
                                    "the host refuses it",
                                )),
                                _ => Ok(()),
                            }),
                        );
                    let mut suspended = 0;
                    let result = loop {
                        if let Poll::Ready(result) = poll!(&mut deploy) {
                            break Some(result);
                        }
                        suspended += 1;
                        assert_compiles_as(&db, &published, "during the deploy");
                        for (version, _) in &versions[2..] {
                            assert!(db.governed_schema(version.version_id()).is_none());
                        }
                        if end == End::Dropped(suspended) {
                            break None;
                        }
                    };
                    drop(deploy);
                    match end {
                        End::Succeeds => {
                            result.unwrap().unwrap();
                            assert!(suspended > 10, "suspended {suspended} times");
                            ends.extend((1..=suspended).map(End::Dropped));
                            let published = db.compiled_at_once();
                            assert_eq!(published.len(), 4);
                            assert_compiles_as(&db, &published, "after the deploy");
                        }
                        End::Fails => {
                            assert!(result.unwrap().is_err());
                            // Those compiled during the deploy, then anew.
                            for (version, eager) in &published {
                                let kept = db.governed_schema(*version).unwrap();
                                assert_eq!(format!("{kept:?}"), format!("{eager:?}"));
                            }
                            assert_compiles_as(&db, &published, "after the failed deploy");
                        }
                        End::Dropped(_) => {
                            assert_compiles_as(&db, &published, "after the dropped deploy");
                        }
                    }
                }
            });
        }

        /// Every version of a history compiles late to what compiling them
        /// all at once gives, under the permissions current by then: after
        /// each admission, after bundles with other permissions are
        /// published, and after a restart under changed permissions.
        ///
        /// ```text
        /// open v1, reads allowed ──► admit v2..v4 ──► publish a bundle, reads denied
        ///   restart on v1, reads denied ──► every version now denies reads
        /// ```
        #[test]
        fn a_version_compiled_late_has_the_permissions_of_one_compiled_at_once() {
            block_on(async {
                let sql = EmulatedObjectSql::open_in_memory().unwrap();
                let open = lineage(&PolicyExpr::True);
                let closed = lineage(&PolicyExpr::False);
                let db = open_on(&sql, &open[0].0).await;
                for (at, (schema, lenses)) in open.iter().enumerate().skip(1) {
                    db.admit_schema_with_lenses(schema.clone(), lenses)
                        .await
                        .unwrap();
                    let published = db.compiled_at_once();
                    assert_eq!(published.len(), at + 1);
                    assert_compiles_as(&db, &published, "after an admission");
                }
                let allowed = db.compiled_at_once();
                db.publish_bundle(closed[0].0.public_schema())
                    .await
                    .unwrap();
                assert_compiles_as(&db, &allowed, "after a bundle was published");
                assert_compiles_as(&db, &db.compiled_at_once(), "beside a bundle");
                drop(db);

                let db = open_on(&sql, &closed[0].0).await;
                let denied = db.compiled_at_once();
                assert_eq!(denied.len(), allowed.len());
                assert_compiles_as(&db, &denied, "after a restart");
                for (version, before) in &allowed {
                    let after = db.governed_schema(*version).unwrap();
                    let read = |schema: &crate::values::Schema| {
                        format!("{:?}", schema.table("notes").unwrap().policies)
                    };
                    assert_ne!(read(&after), read(before), "the restart's permissions");
                }
            });
        }

        /// After a restart nothing is compiled until a session asks, and
        /// any number of sessions on a version share one compiled schema.
        ///
        /// White-box on purpose: sharing changes no result, only its cost.
        #[test]
        fn sessions_on_a_version_share_one_compiled_schema() {
            block_on(async {
                let sql = EmulatedObjectSql::open_in_memory().unwrap();
                let versions = lineage(&PolicyExpr::True);
                let db = open_on(&sql, &versions[0].0).await;
                for (schema, lenses) in &versions[1..] {
                    db.admit_schema_with_lenses(schema.clone(), lenses)
                        .await
                        .unwrap();
                }
                drop(db);
                let db = open_on(&sql, &versions[0].0).await;
                assert_eq!(db.forget_compiled(), 0, "opening compiles none");
                for (schema, _) in &versions[..2] {
                    let version = schema.version_id();
                    let first = db.governed_schema(version).unwrap();
                    for _ in 0..50 {
                        assert!(Rc::ptr_eq(&first, &db.governed_schema(version).unwrap()));
                        let pinned = db.pinned_view(version, None).await.unwrap().unwrap();
                        assert!(pinned.governed_schema(version).is_some());
                    }
                }
                assert_eq!(db.forget_compiled(), 2, "only the versions asked for");
            });
        }

        /// Alice's cached host read must select the current handle on each side of a
        /// nested rollback. This backend checks the handle's depth after each suspension.
        /// Alice writes → nested write and read → undo nested write → read outer write.
        #[test]
        fn cached_host_reads_use_the_active_transaction_after_suspending() {
            use crate::host::HostTable;
            use crate::storage::Scoped;
            block_on(async {
                let conn = storage();
                let table = HostTable::new("notes");
                conn.execute_batch("CREATE TABLE _jazz_host_notes(k BLOB PRIMARY KEY, v BLOB)")
                    .await
                    .unwrap();
                let alice = (b"a".to_vec(), b"outer".to_vec());
                let bob = (b"b".to_vec(), b"inner".to_vec());
                let insert = "INSERT INTO _jazz_host_notes VALUES (?1, ?2)";
                conn.db_scope("outer", async || {
                    conn.execute(insert, [&alice.0, &alice.1]).await.unwrap();
                    conn.db_scope_then("inner", async || {
                        conn.execute(insert, [&bob.0, &bob.1]).await.unwrap();
                        assert_eq!(
                            conn.read_host_prefix(table, b"").await.unwrap(),
                            [alice.clone(), bob.clone()]
                        );
                        Scoped::Undo(())
                    })
                    .await?;
                    assert_eq!(
                        conn.read_host_prefix(table, b"").await.unwrap(),
                        std::slice::from_ref(&alice)
                    );
                    Ok(())
                })
                .await
                .unwrap();
                assert_eq!(conn.read_host_prefix(table, b"").await.unwrap(), [alice]);
            });
        }

        #[test]
        fn origin_callback_serializes_overlapping_writes_on_its_handle() {
            block_on(async {
                let db = open().await;
                let key = crate::tx::TxId::new(
                    jazz_types::time::TxTime(1),
                    NodeUuid::from_bytes([2; 16]),
                );
                let author = AuthorSubject::SYSTEM;
                db.write_as_origin(key, &author, async |scoped| {
                    let first = scoped.insert("notes", Default::default(), Default::default());
                    let second = scoped.insert("notes", Default::default(), Default::default());
                    let (first, second) = futures::join!(first, second);
                    second?;
                    first
                })
                .await
                .unwrap();
                let query = db.prepare_query(&db.table("notes")).unwrap();
                assert_eq!(db.read(&query).await.unwrap().len(), 2);
            });
        }

        #[test]
        fn an_upstream_detaches_during_sql_and_its_advice_cannot_cross_a_reconnect() {
            use crate::db::sync::duplex;
            use jazz_protocol::protocol::{PermissionAdvice, PermissionAdviceAction};
            block_on(async {
                let db = open().await;
                let (peer, _remote) = duplex();
                let old = db.connect_upstream(peer).await;
                let mut insert =
                    Box::pin(db.insert("notes", Default::default(), Default::default()));
                assert!(poll!(&mut insert).is_pending());
                assert_eq!(db.pending_upload_count(), 0);
                assert_eq!(db.upload_status().pending, 0);
                assert_eq!(db.own_upload_progress(), (0, 0));
                assert_eq!(db.settled_upstream(), 0);
                let _queued = db.owes_requests_sent();
                assert!(!db.owes_chunk_requests());
                assert!(!db.awaiting_chunks());
                assert!(db.unsupported_schema_versions().is_empty());
                assert_eq!(db.next_chunk_pull_tick_ms(), None);
                assert!(!db.shard().is_shard());
                assert_eq!(db.shard().lowest_hold(), None);
                assert_eq!(db.shard().waits_out(), None);
                let request = db.request_permission_advice(
                    PermissionAdviceAction::Insert {
                        table: "notes".into(),
                        cells: Default::default(),
                    },
                    None,
                );
                assert!(db.detach_connection(&old));
                assert!(!db.detach_connection(&old));
                assert!(db.upstream_refusal(&old).is_none());
                insert.await.unwrap();
                let (next, _remote) = duplex();
                let current = db.connect_upstream(next).await;
                assert!(!db.detach_connection(&old));
                assert_eq!(
                    db.permission_advice(request).await,
                    PermissionAdvice::Unknown
                );
                assert!(db.detach_connection(&current));
            });
        }

        #[test]
        fn disconnect_stops_delivery_while_the_subscribers_join_is_in_sql() {
            use crate::db::sync::{SyncMessage, Transport, duplex};
            use crate::wire::TransportError;
            use std::{cell::Cell, rc::Rc};
            struct Incoming {
                transport: Box<dyn Transport>,
                received: Rc<Cell<bool>>,
            }
            impl Transport for Incoming {
                fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
                    self.transport.send(message)
                }
                fn try_recv(&mut self) -> Option<SyncMessage> {
                    let message = self.transport.try_recv()?;
                    self.received.set(true);
                    Some(message)
                }
            }
            block_on(async {
                let db = open().await;
                db.set_authority().await.unwrap();
                let (peer, mut client) = duplex();
                let received = Rc::new(Cell::new(false));
                let old = db
                    .accept_subscriber(
                        Box::new(Incoming {
                            transport: peer,
                            received: received.clone(),
                        }),
                        AuthorSubject::SYSTEM,
                    )
                    .await
                    .unwrap();
                let join = SyncMessage::Join {
                    version: *db.current_schema().version_id().as_bytes(),
                    known: vec![],
                };
                client.send(join.clone()).unwrap();
                let mut tick = Box::pin(db.tick());
                while !received.get() {
                    assert!(poll!(&mut tick).is_pending());
                }
                assert!(client.try_recv().is_none());
                db.disconnect_subscriber(old);
                assert_eq!(db.open_subscribers(), 0);
                tick.await.unwrap();
                assert!(client.try_recv().is_none());

                let (peer, mut next) = duplex();
                let new = db
                    .accept_subscriber(peer, AuthorSubject::SYSTEM)
                    .await
                    .unwrap();
                assert_eq!(old.slot(), new.slot());
                db.disconnect_subscriber(old);
                next.send(join).unwrap();
                db.tick().await.unwrap();
                assert!(next.try_recv().is_some());
            });
        }

        /// Alice's insert yields inside the host transaction. Bob's insert and a
        /// tick queue behind it. An independent synchronous getter remains usable.
        #[test]
        fn overlapping_writes_and_tick_use_their_own_transaction() {
            block_on(async {
                let db = open().await;
                let schema_version = db.current_schema().version_id();
                let query = db.prepare_query(&db.table("notes")).unwrap();
                let abandoned = crate::tools::OpenTransactionId::new();
                db.begin_mergeable(abandoned).await.unwrap();
                let mut alice =
                    Box::pin(db.insert("notes", Default::default(), Default::default()));
                let mut bob = Box::pin(db.insert("notes", Default::default(), Default::default()));
                let mut tick = Box::pin(db.tick());
                assert!(poll!(&mut alice).is_pending());
                assert!(poll!(&mut bob).is_pending());
                assert!(poll!(&mut tick).is_pending());
                db.abandon_transaction_handle(abandoned).unwrap();
                assert!(!db.is_authority());
                assert_eq!(db.echo_probes(), 0);
                assert_eq!(db.replayed_commits(), 0);
                let floor = db.seq_high_water() + 1000;
                db.seed_seq_floor(floor);
                assert_eq!(db.seq_high_water(), floor);
                assert!(db.current_schema().version_id() == schema_version);
                assert!(db.governed_view(schema_version).is_some());
                assert_eq!(db.fanout_stats().woken, 0);
                db.prepare_query(&db.table("notes")).unwrap();
                let (alice, bob, tick) = futures::join!(alice, bob, tick);
                let alice = alice.unwrap();
                let bob = bob.unwrap();
                assert_ne!(alice.row_uuid(), bob.row_uuid());
                assert!(bob.mergeable_tx_id() > floor);
                tick.unwrap();
                assert_eq!(db.read(&query).await.unwrap().len(), 2);
                let mut interrupted =
                    Box::pin(db.insert("notes", Default::default(), Default::default()));
                assert!(poll!(&mut interrupted).is_pending());
                drop(interrupted);
                let error = db.read(&query).await.unwrap_err();
                assert!(error.to_string().contains("reopen the database"), "{error}");
            });
        }
    }
}

#[cfg(any(test, feature = "testing"))]
#[cfg(feature = "sqlite")]
impl Storage<managed_emulation::EmulatedConnection> {
    /// An in-memory store on [`managed_emulation::EmulatedObjectSql`].
    pub fn managed_emulation_in_memory() -> SqlResult<Self> {
        managed_emulation::EmulatedObjectSql::open_in_memory().map(Self::emulated)
    }

    pub fn emulated(host: managed_emulation::EmulatedObjectSql) -> Self {
        Self::from_connection(host.connect())
    }
}

// Lower-level tests: these are the contract every storage owner must meet
// (native SQLite, and a host's SQL such as a Durable Object's), checked on
// both. The whole engine on managed storage is exercised through the
// public Db API by the `managed-storage-emulation` suite.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::options::ErrorCode;

    async fn values(storage: &Storage<impl SqlConnection>) -> Vec<i64> {
        let mut statement = storage
            .prepare("SELECT v FROM t ORDER BY v", false)
            .unwrap();
        statement
            .query_map([], |row| row.get::<_, i64>(0))
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await
            .unwrap()
    }

    async fn insert(storage: &Storage<impl SqlConnection>, v: i64) -> Result<(), Error> {
        storage
            .execute("INSERT INTO t (v) VALUES (?1)", [v])
            .await
            .map(drop)
            .map_err(crate::values::storage)
    }

    fn fail() -> Error {
        Error::new(ErrorCode::Storage, "refused")
    }

    /// ```text
    /// scope ── insert 1 ── Ok   → kept
    /// scope ── insert 2 ── Err  → undone
    /// ```
    #[test]
    fn a_scope_keeps_its_writes_on_ok_and_undoes_them_on_err() {
        async fn check(owner: &str, storage: Storage<impl SqlConnection>) {
            storage
                .execute_batch("CREATE TABLE t (v INTEGER)")
                .await
                .unwrap();
            storage
                .scope("a", async |s| insert(s, 1).await)
                .await
                .unwrap();
            let failed = storage
                .scope("b", async |s| {
                    insert(s, 2).await?;
                    Err::<(), _>(fail())
                })
                .await;
            assert!(failed.is_err(), "{owner}");
            assert_eq!(values(&storage).await, [1], "{owner}");
            assert!(storage.is_autocommit(), "{owner}: nothing stays open");
        }
        crate::options::block_on(check("native", Storage::open_in_memory().unwrap()));
        crate::options::block_on(check(
            "managed",
            Storage::managed_emulation_in_memory().unwrap(),
        ));
    }

    /// An inner scope's failure undoes only its own writes; the outer
    /// scope's commit keeps the rest. An outer failure undoes everything,
    /// including inner scopes that succeeded.
    ///
    /// ```text
    /// outer ── 1 ── inner(2, Err) ── 3 ── Ok   → [1, 3]
    /// outer ── 4 ── inner(5, Ok)  ── Err       → nothing more
    /// ```
    #[test]
    fn scopes_nest() {
        async fn check(owner: &str, storage: Storage<impl SqlConnection>) {
            storage
                .execute_batch("CREATE TABLE t (v INTEGER)")
                .await
                .unwrap();
            storage
                .scope("outer", async |s| {
                    insert(s, 1).await?;
                    let inner = s
                        .scope("inner", async |s| {
                            insert(s, 2).await?;
                            Err::<(), _>(fail())
                        })
                        .await;
                    assert!(inner.is_err());
                    assert!(!s.is_autocommit(), "the outer scope is still open");
                    insert(s, 3).await
                })
                .await
                .unwrap();
            let failed = storage
                .scope("outer", async |s| {
                    insert(s, 4).await?;
                    s.scope("inner", async |s| insert(s, 5).await).await?;
                    Err::<(), _>(fail())
                })
                .await;
            assert!(failed.is_err(), "{owner}");
            assert_eq!(values(&storage).await, [1, 3], "{owner}");
            assert!(storage.is_autocommit(), "{owner}");
        }
        crate::options::block_on(check("native", Storage::open_in_memory().unwrap()));
        crate::options::block_on(check(
            "managed",
            Storage::managed_emulation_in_memory().unwrap(),
        ));
    }

    /// A dry run returns what it found and undoes what it wrote; a unit
    /// that decides to keep returns its value too.
    ///
    /// ```text
    /// scope_then ── insert 1 ── count → 1 ── Undo  → [] and 1 returned
    /// scope_then ── insert 2 ──────────────── Keep  → [2]
    /// ```
    #[test]
    fn scope_then_keeps_or_undoes_as_its_body_decides_and_returns_its_value() {
        async fn check(owner: &str, storage: Storage<impl SqlConnection>) {
            storage
                .execute_batch("CREATE TABLE t (v INTEGER)")
                .await
                .unwrap();
            let seen = storage
                .scope_then("dry", async |s| {
                    insert(s, 1).await.unwrap();
                    Scoped::Undo(values(s).await.len())
                })
                .await
                .unwrap();
            assert_eq!(seen, 1, "{owner}");
            assert_eq!(values(&storage).await, Vec::<i64>::new(), "{owner}");
            let kept = storage
                .scope_then("unit", async |s| Scoped::Keep(insert(s, 2).await))
                .await
                .unwrap();
            assert!(kept.is_ok(), "{owner}");
            assert_eq!(values(&storage).await, [2], "{owner}");
            assert!(storage.is_autocommit(), "{owner}");
        }
        crate::options::block_on(check("native", Storage::open_in_memory().unwrap()));
        crate::options::block_on(check(
            "managed",
            Storage::managed_emulation_in_memory().unwrap(),
        ));
    }

    /// The commit hook runs as the outermost scope commits, and can veto
    /// it, which undoes the scope and runs the rollback hook. Inner scopes
    /// run neither. An outermost scope its body undoes runs exactly one
    /// hook: the rollback hook on managed storage, but the commit hook on
    /// native SQLite, where `ROLLBACK TO; RELEASE` commits the then empty
    /// transaction.
    ///
    /// ```text
    /// outer(inner(1)) ── Ok  → commit hook once, kept
    /// outer(2)        ── Err → one hook (managed: rollback; native: commit)
    /// outer(3) with the commit hook vetoing → undone, rollback hook
    /// ```
    #[test]
    fn hooks_run_as_the_outermost_scope_ends() {
        async fn check(owner: &str, storage: Storage<impl SqlConnection>) {
            use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
            storage
                .execute_batch("CREATE TABLE t (v INTEGER)")
                .await
                .unwrap();
            let commits = Arc::new(AtomicUsize::new(0));
            let rollbacks = Arc::new(AtomicUsize::new(0));
            let veto = Arc::new(AtomicBool::new(false));
            let (c, r, v) = (commits.clone(), rollbacks.clone(), veto.clone());
            storage
                .commit_hook(Some(move || {
                    c.fetch_add(1, Ordering::SeqCst);
                    v.load(Ordering::SeqCst)
                }))
                .unwrap();
            storage
                .rollback_hook(Some(move || {
                    r.fetch_add(1, Ordering::SeqCst);
                }))
                .unwrap();
            storage
                .scope("outer", async |s| {
                    s.scope("inner", async |s| insert(s, 1).await).await
                })
                .await
                .unwrap();
            assert_eq!(commits.load(Ordering::SeqCst), 1, "{owner}");
            let _ = storage
                .scope("outer", async |s| {
                    insert(s, 2).await?;
                    Err::<(), _>(fail())
                })
                .await;
            let (undone_commits, undone_rollbacks) = match owner {
                "managed" => (1, 1),
                _ => (2, 0),
            };
            assert_eq!(commits.load(Ordering::SeqCst), undone_commits, "{owner}");
            assert_eq!(
                rollbacks.load(Ordering::SeqCst),
                undone_rollbacks,
                "{owner}"
            );
            veto.store(true, Ordering::SeqCst);
            let vetoed = storage.scope("outer", async |s| insert(s, 3).await).await;
            assert!(vetoed.is_err(), "{owner}: a vetoed commit fails");
            assert_eq!(
                rollbacks.load(Ordering::SeqCst),
                undone_rollbacks + 1,
                "{owner}"
            );
            assert_eq!(values(&storage).await, [1], "{owner}");
        }
        crate::options::block_on(check("native", Storage::open_in_memory().unwrap()));
        crate::options::block_on(check(
            "managed",
            Storage::managed_emulation_in_memory().unwrap(),
        ));
    }

    /// Statements bind every parameter shape jazz-db uses and read rows
    /// by position and by name, through the same calls on both owners.
    #[test]
    fn statements_bind_and_rows_read_alike_on_both_owners() {
        async fn check(owner: &str, storage: Storage<impl SqlConnection>) {
            storage
                .execute_batch("CREATE TABLE p (n INTEGER, s TEXT, b BLOB, r REAL)")
                .await
                .unwrap();
            storage
                .execute(
                    "INSERT INTO p VALUES (?1, ?2, ?3, ?4)",
                    params![7i64, "seven", vec![7u8], 7.5f64],
                )
                .await
                .unwrap();
            let values: Vec<Value> = vec![Value::Integer(8), Value::Text(b"eight".to_vec())];
            storage
                .execute(
                    "INSERT INTO p (n, s) VALUES (?1, ?2)",
                    params_from_iter(values.iter()),
                )
                .await
                .unwrap();
            let rows: Vec<(i64, String, Option<Vec<u8>>, Option<f64>)> = storage
                .prepare("SELECT n, s, b, r FROM p WHERE n >= ?1 ORDER BY n", true)
                .unwrap()
                .query_map([7i64], |row| {
                    Ok((row.get(0)?, row.get("s")?, row.get(2)?, row.get(3)?))
                })
                .await
                .unwrap()
                .collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(
                rows,
                [
                    (7, "seven".to_owned(), Some(vec![7]), Some(7.5)),
                    (8, "eight".to_owned(), None, None)
                ],
                "{owner}"
            );
            let missing = storage
                .query_row("SELECT n FROM p WHERE n = 9", [], |row| {
                    row.get::<_, i64>(0)
                })
                .await
                .optional()
                .unwrap();
            assert_eq!(missing, None, "{owner}");
        }
        crate::options::block_on(check("native", Storage::open_in_memory().unwrap()));
        crate::options::block_on(check(
            "managed",
            Storage::managed_emulation_in_memory().unwrap(),
        ));
    }

    /// Managed storage refuses what a Durable Object's SQL bridge refuses
    /// ([`durable_object_refusal`]): transaction control in SQL text (its
    /// only transactions are scopes), named parameters, and reading a
    /// write's rows. Integers keep their whole 64-bit range.
    #[test]
    fn managed_storage_refuses_what_a_durable_object_refuses() {
        crate::options::block_on(async {
            let storage = Storage::managed_emulation_in_memory().unwrap();
            storage
                .execute_batch("CREATE TABLE t (v INTEGER)")
                .await
                .unwrap();
            for sql in ["BEGIN", "SAVEPOINT s", "  release s", "COMMIT", "ROLLBACK"] {
                assert!(storage.execute_batch(sql).await.is_err(), "{sql}");
            }
            assert!(
                storage
                    .execute("INSERT INTO t VALUES (:v)", [1i64])
                    .await
                    .is_err()
            );
            assert!(
                storage
                    .query_row("INSERT INTO t VALUES (1) RETURNING v", [], |r| r
                        .get::<_, i64>(0))
                    .await
                    .is_err()
            );
            // Names inside strings and comments are not parameters.
            storage
                .execute("INSERT INTO t VALUES (length(':v @w $x')) -- :y", [])
                .await
                .unwrap();
            for n in [i64::MIN, -(1 << 53) - 1, (1 << 53) + 1, i64::MAX] {
                storage
                    .execute("INSERT INTO t VALUES (?1)", [n])
                    .await
                    .unwrap();
                let read: i64 = storage
                    .query_row("SELECT v FROM t WHERE v = ?1", [n], |r| r.get(0))
                    .await
                    .unwrap();
                assert_eq!(read, n);
            }
            assert!(storage.begin_savepoint("across_calls").is_err());
        })
    }

    /// A scope whose body panics, caught by its host, still leaves the
    /// scope on managed storage: what it wrote is undone, nothing stays
    /// open, the rollback hook ran, and later scopes commit as before.
    #[test]
    fn a_panicking_scope_leaves_managed_storage_usable() {
        crate::options::block_on(async {
            use std::sync::atomic::{AtomicUsize, Ordering};
            let storage = Storage::managed_emulation_in_memory().unwrap();
            storage
                .execute_batch("CREATE TABLE t (v INTEGER)")
                .await
                .unwrap();
            let rollbacks = Arc::new(AtomicUsize::new(0));
            let counted = rollbacks.clone();
            storage
                .rollback_hook(Some(move || {
                    counted.fetch_add(1, Ordering::SeqCst);
                }))
                .unwrap();
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                crate::options::block_on(async {
                    let _ = storage
                        .scope("outer", async |s| {
                            insert(s, 1).await?;
                            s.scope("inner", async |_| -> Result<(), Error> {
                                panic!("injected")
                            })
                            .await
                        })
                        .await;
                })
            }));
            assert!(panicked.is_err());
            assert!(storage.is_autocommit());
            assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
            assert_eq!(values(&storage).await, Vec::<i64>::new());
            storage
                .scope("after", async |s| insert(s, 2).await)
                .await
                .unwrap();
            assert_eq!(values(&storage).await, [2]);
        })
    }
}
