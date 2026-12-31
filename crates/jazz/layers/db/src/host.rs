//! Tables a host keeps in its store's file beside Jazz's own, so one app's
//! state is one SQLite file: a server's schema catalogue and account
//! journal live next to the rows they describe.
//!
//! Each host table is an ordered key-value table named `_jazz_host_<name>`.
//! Application schemas never see them (every `_jazz` table is Jazz's), and
//! they are created on first use, so a file no host wrote has none. Writes
//! commit on the store's own connection, with its `synchronous` setting: a
//! store opened with [`FileOptions::synchronous_full`] makes every returned
//! host write durable.
//!
//! [`StoreFile`] reaches them before a [`Db`] is opened on the file (a
//! server reads its catalogue to know which schema to open with), and
//! [`Db`] reaches them afterwards. Both go through the one connection, so
//! host writes and row writes never contend for the file. A [`HostReader`]
//! reads committed host tables from another thread without waiting for
//! that connection.
//!
//! [`FileOptions::synchronous_full`]: crate::db::FileOptions::synchronous_full
//! [`Db`]: crate::db::Db

#[cfg(feature = "sqlite")]
use std::path::Path;

#[cfg(feature = "sqlite")]
use std::sync::Mutex;

use crate::storage::{OptionalExtension, params};

use crate::catalogue::{CataloguePut, CatalogueRows};
use crate::db::Db;
#[cfg(feature = "sqlite")]
use crate::db::{FileOptions, Journal};
use crate::options::Error;
#[cfg(feature = "sqlite")]
use crate::options::ErrorCode;
#[cfg(feature = "sqlite")]
use crate::storage::DefaultConnection;
use crate::storage::{SqlConnection, Storage};
use crate::values::storage;

/// One host table: `_jazz_host_<name>`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct HostTable(&'static str);

impl HostTable {
    /// `name` is lowercase ASCII letters, digits and `_`.
    pub const fn new(name: &'static str) -> Self {
        let bytes = name.as_bytes();
        assert!(!bytes.is_empty(), "host table name is empty");
        let mut i = 0;
        while i < bytes.len() {
            let b = bytes[i];
            assert!(
                b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_',
                "host table names are lowercase ASCII letters, digits and _"
            );
            i += 1;
        }
        Self(name)
    }

    /// The SQLite table's name.
    pub(crate) fn sql_name(self) -> String {
        format!("_jazz_host_{}", self.0)
    }
}

/// An ordered key-value pair.
pub type HostPair = (Vec<u8>, Vec<u8>);

/// Reads and writes of host tables, on whatever holds the store's
/// connection.
#[async_trait::async_trait(?Send)]
pub trait HostTables {
    /// The value at `key`.
    async fn host_get(&self, table: HostTable, key: &[u8]) -> Result<Option<Vec<u8>>, Error>;
    /// Every pair whose key starts with `prefix`, in key order.
    async fn host_prefix(&self, table: HostTable, prefix: &[u8]) -> Result<Vec<HostPair>, Error>;
    /// Write every pair (replacing what is there) in one commit: all or none.
    async fn host_put_many(&self, table: HostTable, pairs: &[HostPair]) -> Result<(), Error>;
    /// Write `value` unless `key` exists; returns the existing value if so.
    async fn host_put_if_absent(
        &self,
        table: HostTable,
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<Vec<u8>>, Error>;
    /// Remove `key`.
    async fn host_delete(&self, table: HostTable, key: &[u8]) -> Result<(), Error>;
    /// The store's catalogue (see [`crate::catalogue`]).
    async fn catalogue(&self) -> Result<CatalogueRows, Error>;
    /// Publish `put` into the store's catalogue in one commit: all or none.
    async fn catalogue_put(&self, put: &CataloguePut) -> Result<(), Error>;
}

/// A store's file opened and format-checked, before a [`Db`] is opened on it:
/// [`StoreFile::open`] then [`Db::open_file`] is [`Db::open_at`].
pub struct StoreFile<
    #[cfg(feature = "sqlite")] C = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] C,
> {
    pub(crate) authority_namespace: Option<uuid::Uuid>,
    operation: futures::lock::Mutex<()>,
    pub(crate) conn: Storage<C>,
    pub(crate) open_reader: Option<Box<dyn Fn() -> crate::storage::SqlResult<Storage<C>>>>,
}

impl<C: SqlConnection> StoreFile<C> {
    pub(crate) fn chunk_reader(&self) -> Result<Option<Storage<C>>, Error> {
        #[cfg(feature = "sqlite")]
        if let Some(open) = &self.open_reader {
            return open().map(Some).map_err(storage);
        }
        Ok(self.conn.shared_reader())
    }
}
#[cfg(feature = "sqlite")]
impl StoreFile {
    /// Provision an authority with the namespace of its logical database.
    /// Checked inside database initialization, before any initial deployment
    /// commits. Never reuse a namespace for an unrelated database history.
    pub fn with_authority_namespace(mut self, namespace: uuid::Uuid) -> Self {
        self.authority_namespace = Some(namespace);
        self
    }

    /// Open (creating) the file at `path` with `options`, and admit its
    /// storage format (see [`crate::format`]); a refused file is left as it
    /// was. New stores are stamped transactionally with their first write,
    /// not by opening this handle.
    #[cfg(feature = "sqlite")]
    pub async fn open(path: &Path, options: FileOptions) -> Result<Self, Error> {
        // SQLite cannot open a directory; one the Groove engine wrote gets
        // the typed refusal.
        if path.is_dir() {
            crate::format::refuse_groove_store(path)?;
        }
        let flags = rusqlite::OpenFlags::default();
        let conn = match options.vfs {
            None => Storage::open_with_flags(path, flags),
            Some(vfs) => Storage::open_with_flags_and_vfs(path, flags, vfs),
        }
        .map_err(storage)?;
        let synchronous = match (options.journal, options.synchronous_full) {
            (Journal::Memory, _) => "OFF",
            (_, true) => "FULL",
            (_, false) => "NORMAL",
        };
        let journal = match options.journal {
            Journal::Wal => "WAL",
            Journal::Rollback => "TRUNCATE",
            Journal::Memory => "MEMORY",
        };
        let cache_spill = if options.journal == Journal::Wal {
            ""
        } else {
            " PRAGMA cache_spill = OFF;"
        };
        // Before anything writes: a new file takes it on creation.
        if let Some(page_size) = options.page_size {
            conn.execute_batch(&format!("PRAGMA page_size = {page_size}"))
                .await
                .map_err(storage)?;
        }
        // Before the journal mode, which rewrites the header: a refused file
        // is left as it was.
        crate::format::check(&conn).await?;
        // `journal_mode` answers with a row, so it is queried, not batched.
        let mode: String = conn
            .query_row(&format!("PRAGMA journal_mode = {journal}"), [], |r| {
                r.get(0)
            })
            .await
            .map_err(storage)?;
        if !mode.eq_ignore_ascii_case(journal) {
            return Err(Error::new(
                ErrorCode::Storage,
                format!("journal_mode {journal} is not supported on this VFS yet (got {mode})"),
            ));
        }
        conn.execute_batch(&format!(
            "PRAGMA synchronous = {synchronous}; PRAGMA cache_size = -{};{cache_spill}",
            options.cache_kib
        ))
        .await
        .map_err(storage)?;
        Ok(Self {
            authority_namespace: None,
            operation: futures::lock::Mutex::new(()),
            conn,
            open_reader: Some(Box::new({
                let path = path.to_owned();
                let vfs = options.vfs;
                move || Storage::open_read_only(&path, vfs)
            })),
        })
    }

    /// Open the file at `path`, which a writer opened already in WAL mode,
    /// read-only: for a read worker  that runs reads
    /// beside the writer. SQLite refuses any write on it
    /// (`SQLITE_READONLY`), so a read that would write fails instead of
    /// touching the store. `cache_kib` is its own page cache.
    #[cfg(feature = "sqlite")]
    pub async fn open_read_only(
        path: &Path,
        vfs: Option<&'static str>,
        cache_kib: u64,
    ) -> Result<Self, Error> {
        let conn = Storage::open_read_only(path, vfs).map_err(storage)?;
        crate::format::check(&conn).await?;
        let mode: String = conn
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .await
            .map_err(storage)?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(Error::new(
                ErrorCode::Storage,
                format!("read workers are not supported on a {mode} journal yet"),
            ));
        }
        conn.execute_batch(&format!("PRAGMA cache_size = -{cache_kib};"))
            .await
            .map_err(storage)?;
        Ok(Self {
            authority_namespace: None,
            operation: futures::lock::Mutex::new(()),
            conn,
            open_reader: Some(Box::new({
                let path = path.to_owned();
                move || Storage::open_read_only(&path, vfs)
            })),
        })
    }

    /// A store that lives only as long as what is opened on it.
    #[cfg(feature = "sqlite")]
    pub async fn memory() -> Result<Self, Error> {
        let conn = Storage::open_in_memory().map_err(storage)?;
        crate::format::check(&conn).await?;
        Ok(Self {
            conn,
            open_reader: None,
            authority_namespace: None,
            operation: futures::lock::Mutex::new(()),
        })
    }

    /// An in-memory store this process shares by `name`: it lives while any
    /// connection to it is open, so a host keeping one can reopen the store
    /// (or read it with a [`HostReader`]) without losing it.
    #[cfg(feature = "sqlite")]
    pub async fn shared_memory(name: &str) -> Result<Self, Error> {
        let conn =
            Storage::open_with_flags(shared_memory_uri(name), uri_flags()).map_err(storage)?;
        crate::format::check(&conn).await?;
        Ok(Self {
            conn,
            open_reader: None,
            authority_namespace: None,
            operation: futures::lock::Mutex::new(()),
        })
    }
}

/// Reads committed host tables on a connection of its own, so a reader on
/// another thread never waits for work on the store's connection (a WAL
/// file serves readers beside its writer). It sees every write that
/// returned before the read began.
#[cfg(feature = "sqlite")]
pub struct HostReader<
    #[cfg(feature = "sqlite")] C = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] C,
> {
    conn: Mutex<Option<Storage<C>>>,
}

#[cfg(feature = "sqlite")]
impl HostReader {
    /// Read the file at `path`, which a [`StoreFile`] opened already.
    pub fn open(path: &Path, vfs: Option<&'static str>) -> Result<Self, Error> {
        let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
            | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX
            | rusqlite::OpenFlags::SQLITE_OPEN_URI;
        let conn = match vfs {
            None => Storage::open_with_flags(path, flags),
            Some(vfs) => Storage::open_with_flags_and_vfs(path, flags, vfs),
        }
        .map_err(storage)?;
        Ok(Self::from_storage(conn))
    }

    /// Read the store [`StoreFile::shared_memory`] opened by `name`.
    pub fn shared_memory(name: &str) -> Result<Self, Error> {
        Storage::open_with_flags(shared_memory_uri(name), uri_flags())
            .map(Self::from_storage)
            .map_err(storage)
    }
}

#[cfg(feature = "sqlite")]
impl<C: SqlConnection> HostReader<C> {
    /// Read host tables on an independently opened storage handle.
    pub fn from_storage(conn: Storage<C>) -> Self {
        Self {
            conn: Mutex::new(Some(conn)),
        }
    }

    fn read<T>(&self, f: impl FnOnce(&Storage<C>) -> Result<T, Error>) -> Result<T, Error> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| Error::new(ErrorCode::Storage, "host reader lock poisoned"))?;
        match &*conn {
            Some(conn) => f(conn),
            None => Err(Error::new(ErrorCode::Storage, "host reader is closed")),
        }
    }

    /// The value at `key`.
    pub fn get(&self, table: HostTable, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        self.read(|conn| crate::options::block_on(get(conn, table, key)))
    }

    /// Every pair whose key starts with `prefix`, in key order.
    pub fn prefix(&self, table: HostTable, prefix: &[u8]) -> Result<Vec<HostPair>, Error> {
        self.read(|conn| crate::options::block_on(prefix_scan(conn, table, prefix)))
    }

    /// The store's catalogue as committed (see [`crate::catalogue`]).
    pub fn catalogue(&self) -> Result<CatalogueRows, Error> {
        self.read(|conn| crate::options::block_on(crate::catalogue::read(conn)))
    }

    /// Run `f` on the read-only connection, for host tables that
    /// [`StoreFile::host_write`] shaped. A table no write created yet is
    /// missing here: `f` must not assume it exists.
    pub fn sql<T>(&self, f: impl FnOnce(&Storage<C>) -> Result<T, Error>) -> Result<T, Error> {
        self.read(f)
    }

    /// Close the connection; reads fail afterwards. Close readers before
    /// the store's own connection, which then checkpoints the WAL as the
    /// file's last connection.
    pub fn close(&self) {
        if let Ok(mut conn) = self.conn.lock() {
            conn.take();
        }
    }
}

/// SQLite's `memdb` VFS shares a database whose name starts with `/`
/// between the process's connections.
#[cfg(feature = "sqlite")]
fn shared_memory_uri(name: &str) -> String {
    format!("file:/{name}?vfs=memdb")
}

#[cfg(feature = "sqlite")]
fn uri_flags() -> rusqlite::OpenFlags {
    rusqlite::OpenFlags::default() | rusqlite::OpenFlags::SQLITE_OPEN_URI
}

impl<C: SqlConnection> StoreFile<C> {
    /// A store on `storage` a host opened (a Durable Object's SQL:
    /// [`Storage::from_connection`]), admitted as a file is, with no path:
    /// its chunks live in the store itself.
    pub async fn from_storage(storage: Storage<C>) -> Result<Self, Error> {
        crate::format::check(&storage).await?;
        Ok(Self {
            operation: futures::lock::Mutex::new(()),
            authority_namespace: None,
            conn: storage,
            open_reader: None,
        })
    }

    /// Run a host write on this connection and return its result after commit.
    pub async fn host_write<T>(
        &self,
        name: &str,
        f: impl AsyncFnOnce(&Storage<C>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let _operation = self.operation.lock().await;
        self.conn
            .scope(name, async |conn| {
                crate::format::admit(conn).await?;
                f(conn).await
            })
            .await
    }
}

#[async_trait::async_trait(?Send)]
impl<C: SqlConnection> HostTables for StoreFile<C> {
    async fn host_get(&self, table: HostTable, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        let _operation = self.operation.lock().await;
        get(&self.conn, table, key).await
    }

    async fn host_prefix(&self, table: HostTable, prefix: &[u8]) -> Result<Vec<HostPair>, Error> {
        let _operation = self.operation.lock().await;
        prefix_scan(&self.conn, table, prefix).await
    }

    async fn host_put_many(&self, table: HostTable, pairs: &[HostPair]) -> Result<(), Error> {
        let _operation = self.operation.lock().await;
        put_many(&self.conn, table, pairs).await
    }

    async fn host_put_if_absent(
        &self,
        table: HostTable,
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<Vec<u8>>, Error> {
        let _operation = self.operation.lock().await;
        put_if_absent(&self.conn, table, key, value).await
    }

    async fn host_delete(&self, table: HostTable, key: &[u8]) -> Result<(), Error> {
        let _operation = self.operation.lock().await;
        delete(&self.conn, table, key).await
    }

    async fn catalogue(&self) -> Result<CatalogueRows, Error> {
        let _operation = self.operation.lock().await;
        crate::catalogue::read(&self.conn).await
    }

    async fn catalogue_put(&self, put: &CataloguePut) -> Result<(), Error> {
        self.host_write("host_write", async |conn| {
            crate::catalogue::put(conn, put).await
        })
        .await
    }
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Run a host write on this connection and return its result after commit.
    pub async fn host_write<T>(
        &self,
        name: &str,
        f: impl AsyncFnOnce(&Storage<Driver>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.with_host_connection(async |conn| conn.scope(name, f).await)
            .await
    }
}

#[async_trait::async_trait(?Send)]
impl<Driver: SqlConnection + Send> HostTables for Db<Driver> {
    async fn host_get(&self, table: HostTable, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        self.with_host_connection(async |conn| get(conn, table, key).await)
            .await
    }

    async fn host_prefix(&self, table: HostTable, prefix: &[u8]) -> Result<Vec<HostPair>, Error> {
        self.with_host_connection(async |conn| prefix_scan(conn, table, prefix).await)
            .await
    }

    async fn host_put_many(&self, table: HostTable, pairs: &[HostPair]) -> Result<(), Error> {
        self.with_host_connection(async |conn| put_many(conn, table, pairs).await)
            .await
    }

    async fn host_put_if_absent(
        &self,
        table: HostTable,
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<Vec<u8>>, Error> {
        self.with_host_connection(async |conn| put_if_absent(conn, table, key, value).await)
            .await
    }

    async fn host_delete(&self, table: HostTable, key: &[u8]) -> Result<(), Error> {
        self.with_host_connection(async |conn| delete(conn, table, key).await)
            .await
    }

    async fn catalogue(&self) -> Result<CatalogueRows, Error> {
        self.with_host_connection(crate::catalogue::read).await
    }

    async fn catalogue_put(&self, put: &CataloguePut) -> Result<(), Error> {
        self.host_write("host_write", async |conn| {
            crate::catalogue::put(conn, put).await
        })
        .await
    }
}

#[cfg(any(test, feature = "testing"))]
impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Tests: a host write that fails half done. Writes `pairs` inside the
    /// write's savepoint, then panics before releasing it.
    pub async fn host_put_many_then_panic_for_test(
        &self,
        table: HostTable,
        pairs: &[HostPair],
    ) -> Result<(), Error> {
        self.with_host_connection(async |conn| {
            conn.begin_savepoint("host_write")?;
            create(conn, table).await?;
            for (key, value) in pairs {
                conn.execute(
                    &format!(
                        "INSERT OR REPLACE INTO {} (k, v) VALUES (?1, ?2)",
                        table.sql_name()
                    ),
                    params![key, value],
                )
                .await
                .map_err(storage)?;
            }
            panic!("injected failure mid host write")
        })
        .await
    }
}

/// Whether `table` exists yet; reads of one that does not find nothing.
async fn create(conn: &Storage<impl SqlConnection>, table: HostTable) -> Result<(), Error> {
    conn.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS {} (k BLOB PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID",
        table.sql_name()
    ))
    .await
    .map_err(storage)
}

async fn get(
    conn: &Storage<impl SqlConnection>,
    table: HostTable,
    key: &[u8],
) -> Result<Option<Vec<u8>>, Error> {
    if !conn.host_table_exists(table).await.map_err(storage)? {
        return Ok(None);
    }
    (async {
        let mut statement = conn.prepare(
            &format!("SELECT v FROM {} WHERE k = ?1", table.sql_name()),
            true,
        )?;
        statement
            .query_row([key], |row| row.get(0))
            .await
            .optional()
    })
    .await
    .map_err(storage)
}

async fn prefix_scan(
    conn: &Storage<impl SqlConnection>,
    table: HostTable,
    prefix: &[u8],
) -> Result<Vec<HostPair>, Error> {
    conn.read_host_prefix(table, prefix).await.map_err(storage)
}

async fn put_many(
    conn: &Storage<impl SqlConnection>,
    table: HostTable,
    pairs: &[HostPair],
) -> Result<(), Error> {
    if pairs.is_empty() {
        return Ok(());
    }
    conn.scope("host_write", async |conn| {
        crate::format::admit(conn).await?;
        create(conn, table).await?;
        let mut statement = conn
            .prepare(
                &format!(
                    "INSERT OR REPLACE INTO {} (k, v) VALUES (?1, ?2)",
                    table.sql_name()
                ),
                true,
            )
            .map_err(storage)?;
        for (key, value) in pairs {
            statement
                .execute(params![key, value])
                .await
                .map_err(storage)?;
        }
        Ok(())
    })
    .await
}

pub(crate) async fn put_if_absent(
    conn: &Storage<impl SqlConnection>,
    table: HostTable,
    key: &[u8],
    value: &[u8],
) -> Result<Option<Vec<u8>>, Error> {
    conn.scope("host_write", async |conn| {
        crate::format::admit(conn).await?;
        create(conn, table).await?;
        let existing: Option<Vec<u8>> = (async {
            let mut statement = conn.prepare(
                &format!("SELECT v FROM {} WHERE k = ?1", table.sql_name()),
                true,
            )?;
            statement
                .query_row([key], |row| row.get(0))
                .await
                .optional()
        })
        .await
        .map_err(storage)?;
        if existing.is_none() {
            (async {
                let mut statement = conn.prepare(
                    &format!("INSERT INTO {} (k, v) VALUES (?1, ?2)", table.sql_name()),
                    true,
                )?;
                statement.execute(params![key, value]).await
            })
            .await
            .map_err(storage)?;
        }
        Ok(existing)
    })
    .await
}

async fn delete(
    conn: &Storage<impl SqlConnection>,
    table: HostTable,
    key: &[u8],
) -> Result<(), Error> {
    if !conn.host_table_exists(table).await.map_err(storage)? {
        return Ok(());
    }
    (async {
        let mut statement = conn.prepare(
            &format!("DELETE FROM {} WHERE k = ?1", table.sql_name()),
            true,
        )?;
        statement.execute([key]).await
    })
    .await
    .map(|_| ())
    .map_err(storage)
}

#[cfg(test)]
mod tests {
    use crate::storage::StatementStatus;
    use crate::storage::Storage;

    /// Reprepares of a cached `LIMIT ?` read run `runs` times on `conn`.
    fn reprepares(conn: &Storage, runs: i64) -> i32 {
        crate::options::block_on(
            conn.execute_batch("CREATE TABLE t (x INTEGER); INSERT INTO t VALUES (1), (2), (3);"),
        )
        .unwrap();
        let sql = "SELECT x FROM t ORDER BY x LIMIT ?1 OFFSET ?2";
        for _ in 0..runs {
            let mut stmt = conn.prepare(sql, true).unwrap();
            let rows: Vec<i64> = crate::options::block_on(
                crate::options::block_on(stmt.query_map([2i64, 0], |r| r.get::<_, i64>(0)))
                    .unwrap()
                    .collect::<Vec<_>>(),
            )
            .unwrap();
            assert_eq!(rows, [1, 2]);
        }
        conn.prepare(sql, true)
            .unwrap()
            .reset_status(StatementStatus::RePrepare)
    }

    #[test]
    fn a_cached_limit_read_is_not_planned_again_on_each_run() {
        // The cost this guards against: rebinding `LIMIT ?` expires it.
        let plain = Storage::open_in_memory().unwrap();
        assert!(
            reprepares(&plain, 5) >= 4,
            "SQLite no longer expires on LIMIT rebinds"
        );

        let conn = Storage::open_in_memory().unwrap();
        conn.configure_for_db().unwrap();
        assert_eq!(reprepares(&conn, 5), 0);
    }
}
