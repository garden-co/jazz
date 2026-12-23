//! One application's account registry, kept as its current state in two
//! host tables of the app's store file ([`crate::portable::accounts`]),
//! over native's [`HostSql`]: lookups on the read connection, commands on
//! the store's thread, durable before they answer.
//!
//! Nothing is cached: a login is one primary-key read of committed state,
//! and a command reads what it needs, decides and writes in one savepoint
//! that is durable before the command answers. Opening reads nothing, and a
//! second owner of the same file cannot decide from stale state.

use jazz::account_registry::{
    AccountCommand, AccountCommandResult, AccountId, Assignment, Principal,
};
use uuid::Uuid;

use crate::kv::HostSql;
use crate::portable::accounts::{self as registry, unavailable};
pub(crate) use crate::portable::accounts::{LoginOrRegisterResult, RegistryError};
use crate::portable::encryption_settings::{
    ClassicalKeys, EncryptionKeyCounts, EncryptionSettings,
};
use crate::runtime::HostJob;

pub(crate) struct StoredAccountRegistry {
    storage: HostSql,
}

impl StoredAccountRegistry {
    /// Open the registry in `storage`, creating its tables in a new file.
    pub(crate) fn open(storage: HostSql) -> Result<Self, RegistryError> {
        storage
            .request(HostJob::OpenRegistry)
            .map_err(unavailable)?;
        Ok(Self { storage })
    }

    /// Resolve current admission from committed state.
    pub(crate) fn login(&mut self, principal: &Principal) -> Result<Assignment, RegistryError> {
        self.storage
            .read(|reader| reader.login(principal))
            .map_err(unavailable)?
    }

    /// Atomically resolve an external identity or durably create its first
    /// assignment. Only an unassigned identity may register; revocation is
    /// never undone.
    pub(crate) fn login_or_register(
        &mut self,
        principal: &Principal,
    ) -> Result<LoginOrRegisterResult, RegistryError> {
        let this = std::cell::RefCell::new(self);
        jazz::db::block_on(registry::login_or_register_by(
            principal,
            || AccountId(Uuid::new_v4()),
            async |principal| this.borrow_mut().login(principal),
            async |command| this.borrow_mut().execute(command),
        ))
    }

    /// Decide and write in one savepoint: the result is durable when it
    /// returns, and a refused or failed command writes nothing.
    pub(crate) fn execute(
        &mut self,
        command: &AccountCommand,
    ) -> Result<AccountCommandResult, RegistryError> {
        self.storage
            .request(|reply| HostJob::ExecuteAccount(command.clone(), reply))
            .map_err(unavailable)?
    }

    /// Record that `principal`'s sessions authenticated before `before_ms`
    /// (Unix milliseconds, the app backend's clock) are revoked; see
    /// [`registry::revoke_sessions`]. Returns the mark now in force.
    pub(crate) fn revoke_sessions(
        &mut self,
        principal: &Principal,
        before_ms: u64,
    ) -> Result<u64, RegistryError> {
        self.storage
            .request(|reply| HostJob::RevokeSessions {
                principal: principal.clone(),
                before_ms,
                now_ms: unix_now_ms(),
                reply,
            })
            .map_err(unavailable)
    }

    /// The app's backend signing key kept in the store, generated and kept
    /// on first use (see [`crate::portable::backend_signing_key::stored`]).
    pub(crate) fn backend_signing_key(
        &mut self,
    ) -> Result<crate::portable::backend_signing_key::Key, RegistryError> {
        self.storage
            .request(HostJob::BackendSigningKey)
            .map_err(unavailable)
    }

    /// Store a verified publish in one savepoint (see
    /// [`crate::portable::device_account_keys::apply_publish`]).
    pub(crate) fn publish_device_account_key(
        &mut self,
        verified: &jazz::tools::identity::VerifiedDeviceAccountKeyPublish,
    ) -> Result<crate::portable::device_account_keys::PublishOutcome, RegistryError> {
        self.storage
            .request(|reply| HostJob::PublishDeviceAccountKey {
                verified: verified.clone(),
                reply,
            })
            .map_err(unavailable)?
    }

    /// The composite key `subject` published, if any.
    pub(crate) fn device_account_key(
        &mut self,
        subject: &str,
    ) -> Result<Option<crate::portable::device_account_keys::PublishedKey>, RegistryError> {
        self.storage
            .read(|reader| reader.device_account_key(subject))
            .map_err(unavailable)?
    }

    /// Counts over device-account identities.
    pub(crate) fn device_account_key_counts(
        &mut self,
    ) -> Result<crate::portable::device_account_keys::KeyCounts, RegistryError> {
        self.storage
            .read(|reader| reader.device_account_key_counts())
            .map_err(unavailable)?
    }

    /// The stage, and under `refuse` whether unpublished accounts remain.
    pub(crate) fn device_account_stage(
        &mut self,
    ) -> Result<crate::portable::device_account_keys::StageSummary, RegistryError> {
        self.storage
            .read(|reader| reader.device_account_stage())
            .map_err(unavailable)?
    }

    pub(crate) fn classical_keys(
        &mut self,
    ) -> Result<crate::portable::device_account_keys::ClassicalKeys, RegistryError> {
        self.storage
            .read(|reader| reader.classical_keys())
            .map_err(unavailable)?
    }

    pub(crate) fn set_classical_keys(
        &mut self,
        stage: crate::portable::device_account_keys::ClassicalKeys,
        allow_lowering: bool,
    ) -> Result<(), RegistryError> {
        self.storage
            .request(|reply| HostJob::SetClassicalKeys(stage, allow_lowering, reply))
            .map_err(unavailable)
    }

    /// The encryption settings in force, once the stage is set to `next`
    /// if given, lowering it only if `allow_lowering` (see
    /// [`HostJob::SetEncryptionSettings`]).
    pub(crate) fn encryption_settings(
        &mut self,
        next: Option<ClassicalKeys>,
        allow_lowering: bool,
    ) -> Result<EncryptionSettings, RegistryError> {
        match next {
            None => self
                .storage
                .read(|reader| reader.encryption_settings())
                .map_err(unavailable)?,
            Some(next) => self
                .storage
                .request(|reply| HostJob::SetEncryptionSettings(next, allow_lowering, reply))
                .map_err(unavailable),
        }
    }

    /// The core's device counts (see [`HostJob::EncryptionKeyCounts`]) and
    /// the setting.
    pub(crate) fn encryption_key_counts(
        &mut self,
        app_id: String,
        environment: String,
    ) -> Result<EncryptionKeyCounts, RegistryError> {
        let settings = self.encryption_settings(None, false)?;
        let classical_keys = settings.classical_keys;
        let counts = self
            .storage
            .request(|reply| HostJob::EncryptionKeyCounts(app_id, environment, settings, reply))
            .map_err(unavailable)?;
        Ok(EncryptionKeyCounts::new(counts, classical_keys))
    }

    /// The latest session revocation mark recorded for `principal`.
    pub(crate) fn sessions_revoked_before(
        &mut self,
        principal: &Principal,
    ) -> Result<Option<u64>, RegistryError> {
        self.storage
            .read(|reader| reader.sessions_revoked_before(principal))
            .map_err(unavailable)?
    }
}

fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::portable::accounts::REVOCATION_MARK_RETENTION_MS;
    use crate::portable::accounts::RegistryFounders;
    use jazz::account_registry::AccountError;
    use jazz::db::AccountRegistryView;
    use jazz::storage::{Cell, Cursor, SqlResult, Storage, TransactionBody, Value};
    use std::collections::VecDeque;
    use std::future::Future;
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::Poll;

    fn principal(subject: &str) -> Principal {
        Principal {
            issuer: "https://issuer.example".into(),
            subject: subject.into(),
        }
    }

    /// Alice registers before the runtime opens and Bob afterwards. On either
    /// provider, the read connection sees each assignment when its reply arrives.
    #[test]
    fn queued_account_writes_commit_on_the_idle_and_running_store() {
        use crate::runtime::{AppStore, ManagedStore, NodeRole, StorageConfig};
        use jazz::storage::managed_emulation::EmulatedObjectSql;
        use jazz::tools::public_schema::{ColumnType, SchemaBuilder, TableSchema};

        let backend = EmulatedObjectSql::open_in_memory().unwrap();
        let managed = StorageConfig::managed(ManagedStore(Arc::new(move || {
            Storage::from_connection(backend.clone().connect())
        })));
        for store in [
            AppStore::memory().unwrap(),
            AppStore::open(&managed).unwrap(),
        ] {
            let mut registry = StoredAccountRegistry::open(store.sql().unwrap()).unwrap();
            let alice = principal("alice");
            let first = registry.login_or_register(&alice).unwrap();
            assert_eq!(registry.login(&alice).unwrap(), first.assignment);

            let schema = jazz::schema::JazzSchema::new(
                &SchemaBuilder::new()
                    .table(TableSchema::builder("notes").column("body", ColumnType::Text))
                    .build(),
            )
            .unwrap();
            let _runtime = store.start_runtime(schema, NodeRole::Core, false).unwrap();
            let bob = principal("bob");
            let second = registry.login_or_register(&bob).unwrap();
            assert_eq!(registry.login(&bob).unwrap(), second.assignment);
            store.close().unwrap();
        }
    }

    // A session revocation mark never moves back, and recording one forgets
    // marks past their retention, so the table doesn't grow with every
    // sign-out ever made.
    #[test]
    fn session_revocation_marks_move_forward_and_old_ones_are_forgotten() {
        let store = crate::runtime::AppStore::memory().unwrap();
        let mut registry = StoredAccountRegistry::open(store.sql().unwrap()).unwrap();
        let (alice, bob) = (principal("alice"), principal("bob"));
        let now = unix_now_ms();
        assert_eq!(registry.sessions_revoked_before(&alice).unwrap(), None);
        assert_eq!(registry.revoke_sessions(&alice, now).unwrap(), now);
        assert_eq!(registry.revoke_sessions(&alice, now - 1).unwrap(), now);
        assert_eq!(registry.sessions_revoked_before(&alice).unwrap(), Some(now));

        let long_ago = now - REVOCATION_MARK_RETENTION_MS - 1;
        assert_eq!(registry.revoke_sessions(&bob, long_ago).unwrap(), long_ago);
        // The next mark recorded (anyone's) forgets Bob's old one, not Alice's.
        registry.revoke_sessions(&alice, now).unwrap();
        assert_eq!(registry.sessions_revoked_before(&bob).unwrap(), None);
        assert_eq!(registry.sessions_revoked_before(&alice).unwrap(), Some(now));
    }

    #[test]
    fn a_second_owner_of_the_same_file_decides_from_committed_state() {
        let dir = tempfile::tempdir().unwrap();
        let storage = crate::runtime::StorageConfig::data_dir(dir.path());
        let open = || {
            StoredAccountRegistry::open(
                crate::runtime::AppStore::open(&storage)
                    .unwrap()
                    .sql()
                    .unwrap(),
            )
            .unwrap()
        };
        let mut first = open();
        let mut second = open();
        let alice = first.login_or_register(&principal("alice")).unwrap();
        assert!(alice.created);
        // The second owner sees Alice's assignment instead of registering
        // her again, and its own write is visible to the first.
        assert_eq!(
            second.login_or_register(&principal("alice")).unwrap(),
            LoginOrRegisterResult {
                assignment: alice.assignment,
                created: false
            }
        );
        let bob = second.login_or_register(&principal("bob")).unwrap();
        assert_eq!(first.login(&principal("bob")).unwrap(), bob.assignment);
    }

    // Read the same small SQLite fixture through the host SQL interface, where
    // starting a query and advancing its cursor can both suspend.
    struct SuspendingRegistrySql {
        conn: Mutex<rusqlite::Connection>,
        caller_resumed: Arc<AtomicBool>,
    }

    struct RegistryRows {
        columns: Vec<String>,
        rows: VecDeque<Vec<Value>>,
        current: Option<Vec<Value>>,
        caller_resumed: Arc<AtomicBool>,
    }

    async fn yield_to_caller(caller_resumed: &AtomicBool) {
        // Require the caller to drive the next poll. A nested blocking
        // executor reaches the assertion instead of hanging the test.
        let mut yielded = false;
        std::future::poll_fn(|cx| {
            if yielded {
                assert!(
                    caller_resumed.load(Ordering::Relaxed),
                    "the registry lookup must yield to its caller while waiting for SQL"
                );
                Poll::Ready(())
            } else {
                yielded = true;
                caller_resumed.store(false, Ordering::Relaxed);
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        })
        .await;
    }

    impl Cursor for RegistryRows {
        async fn next(&mut self) -> SqlResult<Option<&[Value]>> {
            yield_to_caller(&self.caller_resumed).await;
            self.current = self.rows.pop_front();
            Ok(self.current.as_deref())
        }

        fn columns(&self) -> &[String] {
            &self.columns
        }
    }

    jazz::storage::test_host_connection!(RegistryConnection, SuspendingRegistrySql, RegistryRows);

    impl SuspendingRegistrySql {
        async fn query(&self, sql: &str, params: &[Value]) -> SqlResult<RegistryRows> {
            yield_to_caller(&self.caller_resumed).await;
            let conn = self.conn.lock().unwrap();
            let mut statement = conn.prepare_cached(sql)?;
            let columns: Vec<_> = statement
                .column_names()
                .into_iter()
                .map(str::to_owned)
                .collect();
            let params = params.iter().map(jazz::storage::ToSql::as_cell);
            let mut rows = statement.query(rusqlite::params_from_iter(params))?;
            let mut result = VecDeque::new();
            while let Some(row) = rows.next()? {
                let cells = (0..columns.len())
                    .map(|index| row.get_ref(index).map(|cell| Value::from(Cell::from(cell))))
                    .collect::<Result<_, _>>()?;
                result.push_back(cells);
            }
            Ok(RegistryRows {
                columns,
                rows: result,
                current: None,
                caller_resumed: Arc::clone(&self.caller_resumed),
            })
        }

        async fn execute(&self, _: &str, _: &[Value]) -> SqlResult<usize> {
            unreachable!()
        }

        async fn execute_script(&self, _: &str) -> SqlResult<()> {
            unreachable!()
        }

        async fn transaction(&self, _: TransactionBody<'_, Self>) -> SqlResult<()> {
            unreachable!()
        }

        async fn last_insert_rowid(&self) -> SqlResult<i64> {
            unreachable!()
        }

        async fn total_changes(&self) -> SqlResult<u64> {
            unreachable!()
        }

        fn max_parameters(&self) -> usize {
            2
        }
    }

    fn check_registry_on_both_backends(
        dir: &Path,
        view: &RegistryFounders,
        cases: [(AccountId, Option<bool>, bool); 4],
    ) {
        async fn check(
            conn: &Storage<impl jazz::storage::SqlConnection + Send>,
            view: &RegistryFounders,
            cases: [(AccountId, Option<bool>, bool); 4],
        ) {
            for (account, founded_here, another_audience) in cases {
                assert_eq!(
                    view.founded_by_device_account(conn, account).await,
                    Ok(founded_here)
                );
                assert_eq!(
                    view.founded_for_another_audience(conn, account).await,
                    Ok(another_audience)
                );
            }
        }
        let path = dir.join(crate::server::identity::STORE_FILE);
        let open = || {
            rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap()
        };
        let native = Storage::native(open());
        let caller_resumed = Arc::new(AtomicBool::new(false));
        let suspending = Storage::from_connection(
            SuspendingRegistrySql {
                conn: Mutex::new(open()),
                caller_resumed: Arc::clone(&caller_resumed),
            }
            .connect(),
        );
        futures::executor::block_on(async {
            check(&native, view, cases).await;
            let mut check = std::pin::pin!(check(&suspending, view, cases));
            std::future::poll_fn(|cx| {
                let result = check.as_mut().poll(cx);
                if result.is_pending() {
                    caller_resumed.store(true, Ordering::Relaxed);
                }
                result
            })
            .await;
            assert!(caller_resumed.load(Ordering::Relaxed));
        });
    }

    /// Core checks who founded Alice's and Bob's accounts through this view.
    /// A view-level test is needed to observe it yielding during SQL reads.
    #[test]
    fn the_founders_view_tells_device_account_founded_accounts() {
        let dir = tempfile::tempdir().unwrap();
        let storage = crate::runtime::StorageConfig::data_dir(dir.path());
        let store = crate::runtime::AppStore::open(&storage).unwrap();
        let mut registry = StoredAccountRegistry::open(store.sql().unwrap()).unwrap();
        let app = Uuid::from_bytes([7; 16]);
        let external = registry
            .login_or_register(&principal("alice"))
            .unwrap()
            .assignment
            .account;
        let founder = Principal {
            issuer: jazz::identity::DEVICE_ACCOUNT_ISSUER.into(),
            subject: Uuid::from_bytes([9; 16]).to_string(),
        };
        let AccountCommandResult::Assignment(founded) = registry
            .execute(&AccountCommand::FoundDeviceAccount {
                principal: founder,
                app,
            })
            .unwrap()
        else {
            panic!("an assignment");
        };
        let AccountCommandResult::Assignment(other) = registry
            .execute(&AccountCommand::FoundDeviceAccount {
                principal: Principal {
                    issuer: jazz::identity::DEVICE_ACCOUNT_ISSUER.into(),
                    subject: Uuid::from_bytes([8; 16]).to_string(),
                },
                app: Uuid::from_bytes([8; 16]),
            })
            .unwrap()
        else {
            panic!("an assignment");
        };
        let view = RegistryFounders::new(app);
        check_registry_on_both_backends(
            dir.path(),
            &view,
            [
                (founded.account, Some(true), false),
                (other.account, Some(false), true),
                (external, Some(false), false),
                (AccountId(Uuid::from_bytes([3; 16])), None, false),
            ],
        );
    }

    #[test]
    fn a_failed_lookup_read_leaves_the_registry_available() {
        let store = crate::runtime::AppStore::memory().unwrap();
        let mut registry = StoredAccountRegistry::open(store.sql().unwrap()).unwrap();
        let assigned = registry
            .login_or_register(&principal("alice"))
            .unwrap()
            .assignment;
        registry.storage.fail_next_read();
        assert!(matches!(
            registry.login(&principal("alice")),
            Err(RegistryError::Unavailable(_))
        ));
        // A read changes nothing: the next lookup reads again.
        assert_eq!(registry.login(&principal("alice")).unwrap(), assigned);
    }

    #[test]
    fn a_refused_command_writes_nothing_and_expired_links_are_pruned() {
        let store = crate::runtime::AppStore::memory().unwrap();
        let mut registry = StoredAccountRegistry::open(store.sql().unwrap()).unwrap();
        let alice = principal("alice");
        registry.login_or_register(&alice).unwrap();
        let link = |nonce: u128, now: u64| AccountCommand::RequestLink {
            approver: alice.clone(),
            candidate: principal("bob"),
            nonce: Uuid::from_u128(nonce),
            now,
            expires_at: now + 10,
        };
        registry.execute(&link(1, 0)).unwrap();
        assert!(matches!(
            registry.execute(&link(1, 5)),
            Err(RegistryError::Decision(AccountError::IdentifierCollision))
        ));
        let links = || {
            store
                .sql()
                .unwrap()
                .read(|reader| reader.link_count())
                .unwrap()
        };
        assert_eq!(links(), 1);
        // A later request forgets the first, which expired unaccepted.
        registry.execute(&link(2, 20)).unwrap();
        assert_eq!(links(), 1);
        assert!(matches!(
            registry.execute(&AccountCommand::AcceptLink {
                candidate: principal("bob"),
                nonce: Uuid::from_u128(1),
                now: 21,
            }),
            Err(RegistryError::Decision(AccountError::InvalidIntent))
        ));
    }

    #[test]
    fn pruning_keeps_accepted_links_so_a_repeat_accept_answers() {
        let store = crate::runtime::AppStore::memory().unwrap();
        let mut registry = StoredAccountRegistry::open(store.sql().unwrap()).unwrap();
        let alice = principal("alice");
        registry.login_or_register(&alice).unwrap();
        let request = |nonce: u128, candidate: &str, now: u64| AccountCommand::RequestLink {
            approver: alice.clone(),
            candidate: principal(candidate),
            nonce: Uuid::from_u128(nonce),
            now,
            expires_at: now + 10,
        };
        let accept = AccountCommand::AcceptLink {
            candidate: principal("bob"),
            nonce: Uuid::from_u128(1),
            now: 5,
        };
        registry.execute(&request(1, "bob", 0)).unwrap();
        let linked = registry.execute(&accept).unwrap();
        // Long after the link expired, a request prunes expired links.
        registry.execute(&request(2, "carol", 100)).unwrap();
        assert_eq!(registry.execute(&accept).unwrap(), linked);
    }
}
