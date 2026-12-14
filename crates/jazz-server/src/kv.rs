//! The server's own administrative state in the app's store file (see
//! [`jazz::host`]): plain SQL for host tables with columns of their own
//! (the account registry), and a small ordered key-value store over one
//! host table. The schema catalogue has typed tables of its own (see
//! [`jazz::catalogue`]).
//!
//! Writes run on the store's thread, on the one connection the runtime's
//! rows use too, and wait for it (at most the one runtime job or tick slice
//! in progress). The store commits with `synchronous = FULL`, so a returned
//! write is durable and `flush` has nothing left to do. Reads see what was
//! committed when they begin. Reads on a separate connection do not wait
//! for the runtime. Reads on the store thread wait for preceding work.

use std::sync::{Arc, mpsc};

use crate::portable::accounts::{self, RegistryError};
use crate::portable::device_account_keys;
use crate::portable::encryption_settings;
use jazz::account_registry::{Assignment, Principal};
use jazz::db::Error;
use jazz::host::HostReader;
use jazz::host::{HostPair, HostTable, HostTables};

/// Errors are reported as text: callers wrap them in their own error types.
pub(crate) type KvResult<T> = Result<T, String>;

/// Operations served by the independent committed-data connection.
pub(crate) trait CommittedReader: Send + Sync {
    fn close(&self);
    fn catalogue(&self) -> Result<jazz::catalogue::CatalogueRows, Error>;
    fn resolve_for_backend(
        &self,
        principal: &Principal,
    ) -> Result<Result<Assignment, RegistryError>, Error>;
    fn login(&self, principal: &Principal) -> Result<Result<Assignment, RegistryError>, Error>;
    fn sessions_revoked_before(
        &self,
        principal: &Principal,
    ) -> Result<Result<Option<u64>, RegistryError>, Error>;
    fn device_account_key(
        &self,
        subject: &str,
    ) -> Result<Result<Option<device_account_keys::PublishedKey>, RegistryError>, Error>;
    fn device_account_key_counts(
        &self,
    ) -> Result<Result<device_account_keys::KeyCounts, RegistryError>, Error>;
    fn classical_keys(
        &self,
    ) -> Result<Result<device_account_keys::ClassicalKeys, RegistryError>, Error>;
    fn encryption_settings(
        &self,
    ) -> Result<Result<encryption_settings::EncryptionSettings, RegistryError>, Error>;
    #[cfg(test)]
    fn get(&self, table: HostTable, key: &[u8]) -> Result<Option<Vec<u8>>, Error>;
    #[cfg(test)]
    fn prefix(&self, table: HostTable, prefix: &[u8]) -> Result<Vec<HostPair>, Error>;
    #[cfg(test)]
    fn link_count(&self) -> Result<i64, Error>;
}
impl<C: jazz::storage::SqlConnection + Send> CommittedReader for HostReader<C> {
    fn close(&self) {
        HostReader::close(self)
    }
    fn catalogue(&self) -> Result<jazz::catalogue::CatalogueRows, Error> {
        HostReader::catalogue(self)
    }
    fn resolve_for_backend(
        &self,
        principal: &Principal,
    ) -> Result<Result<Assignment, RegistryError>, Error> {
        self.sql(|s| {
            Ok(jazz::db::block_on(accounts::resolve_for_backend(
                s, principal,
            )))
        })
    }
    fn login(&self, principal: &Principal) -> Result<Result<Assignment, RegistryError>, Error> {
        self.sql(|s| Ok(jazz::db::block_on(accounts::login(s, principal))))
    }
    fn sessions_revoked_before(
        &self,
        principal: &Principal,
    ) -> Result<Result<Option<u64>, RegistryError>, Error> {
        self.sql(|s| {
            Ok(jazz::db::block_on(accounts::sessions_revoked_before(
                s, principal,
            )))
        })
    }
    fn device_account_key(
        &self,
        subject: &str,
    ) -> Result<Result<Option<device_account_keys::PublishedKey>, RegistryError>, Error> {
        self.sql(|s| {
            Ok(jazz::db::block_on(device_account_keys::published_key(
                s, subject,
            )))
        })
    }
    fn device_account_key_counts(
        &self,
    ) -> Result<Result<device_account_keys::KeyCounts, RegistryError>, Error> {
        self.sql(|s| Ok(jazz::db::block_on(device_account_keys::counts(s))))
    }
    fn classical_keys(
        &self,
    ) -> Result<Result<device_account_keys::ClassicalKeys, RegistryError>, Error> {
        self.sql(|s| Ok(jazz::db::block_on(device_account_keys::classical_keys(s))))
    }
    fn encryption_settings(
        &self,
    ) -> Result<Result<encryption_settings::EncryptionSettings, RegistryError>, Error> {
        self.sql(|s| {
            Ok(jazz::db::block_on(
                encryption_settings::encryption_settings(s),
            ))
        })
    }
    #[cfg(test)]
    fn get(&self, table: HostTable, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        HostReader::get(self, table, key)
    }
    #[cfg(test)]
    fn prefix(&self, table: HostTable, prefix: &[u8]) -> Result<Vec<HostPair>, Error> {
        HostReader::prefix(self, table, prefix)
    }
    #[cfg(test)]
    fn link_count(&self) -> Result<i64, Error> {
        self.sql(|s| {
            jazz::db::block_on(s.query_row(
                "SELECT count(*) FROM _jazz_host_account_links",
                [],
                |r| r.get(0),
            ))
            .map_err(|e| Error::new(jazz::db::ErrorCode::Storage, e.to_string()))
        })
    }
}

pub(crate) struct HostKv {
    table: HostTable,
    /// Reads go here, seeing what the store committed; servers only write
    /// through `HostKv` and read through the store's thread, so far.
    #[cfg_attr(not(test), allow(dead_code))]
    reader: Arc<dyn CommittedReader>,
    store: crate::runtime::HostSender,
}

impl HostKv {
    pub(crate) fn new(
        table: HostTable,
        reader: Arc<dyn CommittedReader>,
        store: crate::runtime::HostSender,
    ) -> Self {
        Self {
            table,
            reader,
            store,
        }
    }

    /// Run `f` on the store's thread and wait for its answer.
    fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&dyn HostTables, HostTable) -> Result<T, jazz::db::Error> + Send + 'static,
    ) -> KvResult<T> {
        self.call_queued(f, || {})
    }

    /// [`Self::call`], running `queued` once `f` is queued on the store's
    /// thread, before waiting for its answer.
    fn call_queued<T: Send + 'static>(
        &self,
        f: impl FnOnce(&dyn HostTables, HostTable) -> Result<T, jazz::db::Error> + Send + 'static,
        queued: impl FnOnce(),
    ) -> KvResult<T> {
        let (reply, answer) = mpsc::sync_channel(1);
        let table = self.table;
        self.store.send(Box::new(move |tables| {
            let _ = reply.send(f(tables, table).map_err(|error| error.to_string()));
        }))?;
        queued();
        answer
            .recv()
            .map_err(|_| "server store closed before answering".to_owned())?
    }

    /// The value at `key`, read on a connection of its own: what the store
    /// has committed, without waiting for the store's thread (a held runtime
    /// job does not delay it). On a shared in-memory database that
    /// connection is locked out while the store's connection holds a write;
    /// use [`Self::all_on_store`] where that can matter.
    #[cfg(test)]
    pub(crate) fn get(&self, key: &[u8]) -> KvResult<Option<Vec<u8>>> {
        self.reader
            .get(self.table, key)
            .map_err(|error| error.to_string())
    }

    /// Every pair of the table, read on the store's own connection in one
    /// job. This waits for an open write rather than reading through a
    /// second connection, which can be locked out on a memory store.
    /// `queued` runs once the read is queued on the store's thread.
    ///
    /// Awaited, not blocked on: callers run on the server's request
    /// threads, and the store's thread can be busy for as long as its
    /// slowest job (a cold query waiting on storage IO). Blocking a request
    /// thread for that long holds back everything else it would serve, on a
    /// one-vCPU core even WebSocket upgrades and `/health`.
    pub(crate) async fn all_on_store(&self, queued: impl FnOnce()) -> KvResult<Vec<HostPair>> {
        let (reply, answer) = tokio::sync::oneshot::channel();
        let table = self.table;
        self.store.send(Box::new(move |tables| {
            let _ = reply.send(
                jazz::db::block_on(tables.host_prefix(table, &[]))
                    .map_err(|error| error.to_string()),
            );
        }))?;
        queued();
        answer
            .await
            .map_err(|_| "server store closed before answering".to_owned())?
    }

    /// Write `value` at `key` unless a value is there already: the value
    /// in force afterwards, `None` when it is `value`.
    #[cfg(test)]
    pub(crate) fn put_if_absent(&self, key: &[u8], value: &[u8]) -> KvResult<Option<Vec<u8>>> {
        let (key, value) = (key.to_vec(), value.to_vec());
        self.call(move |tables, table| {
            jazz::db::block_on(tables.host_put_if_absent(table, &key, &value))
        })
    }

    #[cfg(test)]
    pub(crate) fn delete(&self, key: &[u8]) -> KvResult<()> {
        let key = key.to_vec();
        self.call(move |tables, table| jazz::db::block_on(tables.host_delete(table, &key)))
    }

    /// Write every pair in one transaction: all or none.
    pub(crate) fn write_many(&self, pairs: &[HostPair]) -> KvResult<()> {
        let pairs = pairs.to_vec();
        self.call(move |tables, table| jazz::db::block_on(tables.host_put_many(table, &pairs)))
    }

    /// Every pair whose key starts with `prefix`, in key order.
    #[cfg(test)]
    pub(crate) fn prefix(&self, prefix: &[u8]) -> KvResult<Vec<HostPair>> {
        self.reader
            .prefix(self.table, prefix)
            .map_err(|error| error.to_string())
    }
}

/// SQL on the host tables a server shapes itself. Writes run like
/// [`HostKv`] writes: on the store's thread, in one savepoint, durable when
/// they return. Reads run on the read-only connection.
pub(crate) struct HostSql {
    reader: Arc<dyn CommittedReader>,
    store: crate::runtime::HostSender,
    /// Tests: the next write commits and then reports an error, the
    /// ambiguous outcome a failed flush has.
    #[cfg(test)]
    fail_next_write: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// Tests: the next read fails.
    #[cfg(test)]
    fail_next_read: std::sync::atomic::AtomicBool,
}

impl HostSql {
    pub(crate) fn new(reader: Arc<dyn CommittedReader>, store: crate::runtime::HostSender) -> Self {
        Self {
            reader,
            store,
            #[cfg(test)]
            fail_next_write: Default::default(),
            #[cfg(test)]
            fail_next_read: Default::default(),
        }
    }

    /// Run `f` on the read-only connection: it sees what was committed
    /// when it began.
    pub(crate) fn read<T>(
        &self,
        f: impl FnOnce(&dyn CommittedReader) -> Result<T, jazz::db::Error>,
    ) -> KvResult<T> {
        #[cfg(test)]
        if self
            .fail_next_read
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err("injected read failure".to_owned());
        }
        f(&*self.reader).map_err(|error| error.to_string())
    }

    /// Queue a named write and wait for its transaction to finish.
    pub(crate) fn request<T>(
        &self,
        job: impl FnOnce(crate::runtime::WriteReply<T>) -> crate::runtime::HostJob,
    ) -> KvResult<T> {
        let (reply, answer) = mpsc::sync_channel(1);
        self.store.enqueue(job(reply))?;
        let written = answer
            .recv()
            .map_err(|_| "server store closed before answering".to_owned())?
            .map_err(|error| error.to_string())?;
        #[cfg(test)]
        if self
            .fail_next_write
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err("injected failure after the write committed".to_owned());
        }
        Ok(written)
    }

    /// Tests: fail the next read.
    #[cfg(test)]
    pub(crate) fn fail_next_read(&self) {
        self.fail_next_read
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Tests: the switch that fails the next write after it commits.
    #[cfg(test)]
    pub(crate) fn failpoint(&self) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
        std::sync::Arc::clone(&self.fail_next_write)
    }
}

#[cfg(test)]
mod tests {
    use crate::runtime::{AppStore, StorageConfig};
    use jazz::host::HostTable;

    const A: HostTable = HostTable::new("test_a");
    const B: HostTable = HostTable::new("test_b");

    #[test]
    fn writes_are_atomic_ordered_and_survive_reopening() {
        let dir = tempfile::tempdir().unwrap();
        let storage = StorageConfig::data_dir(dir.path());
        {
            let store = AppStore::open(&storage).unwrap();
            let kv = store.kv(A).unwrap();
            kv.write_many(&[
                (b"a:2".to_vec(), b"two".to_vec()),
                (b"a:1".to_vec(), b"one".to_vec()),
            ])
            .unwrap();
            kv.write_many(&[(b"b:1".to_vec(), b"b".to_vec())]).unwrap();
            store
                .kv(B)
                .unwrap()
                .write_many(&[(b"a:1".to_vec(), b"other".to_vec())])
                .unwrap();
            store.close().unwrap();
            assert!(
                kv.write_many(&[(b"c".to_vec(), b"c".to_vec())]).is_err(),
                "a closed store takes no writes"
            );
        }
        // One file per app.
        let files: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| !name.ends_with("-wal") && !name.ends_with("-shm"))
            .collect();
        assert_eq!(files, vec!["jazz.sqlite".to_owned()]);
        let store = AppStore::open(&storage).unwrap();
        let kv = store.kv(A).unwrap();
        assert_eq!(
            kv.prefix(b"a:").unwrap(),
            vec![
                (b"a:1".to_vec(), b"one".to_vec()),
                (b"a:2".to_vec(), b"two".to_vec())
            ]
        );
        assert_eq!(
            kv.prefix(b"b:").unwrap(),
            vec![(b"b:1".to_vec(), b"b".to_vec())]
        );
        assert_eq!(kv.prefix(b"c").unwrap(), vec![]);
        assert_eq!(
            store.kv(B).unwrap().prefix(b"a:").unwrap(),
            vec![(b"a:1".to_vec(), b"other".to_vec())]
        );
    }
}
