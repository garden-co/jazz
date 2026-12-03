//! Private stores shared by the client and binding tests.

use std::rc::Rc;

use futures::FutureExt;
use futures::future::LocalBoxFuture;
use jazz_e2ee::Zeroizing;

use crate::{MemoryStore, PrivateStore, StoreError, Stored};

/// Answer a binding's store request from memory on the caller's thread.
pub fn answer_memory_store(store: &MemoryStore, request: String) -> (bool, String) {
    crate::host::bridge::serve(Rc::new(store.clone()))(request)
        .now_or_never()
        .expect("memory store requests finish synchronously")
}

type SaveHook = dyn for<'a> Fn(
    &'a str,
    &'a str,
    &'a [u8],
    Option<u64>,
) -> LocalBoxFuture<'a, Result<(), StoreError>>;

/// A memory store with a hook that can delay or refuse a save.
pub struct StoreWithSaveHook {
    inner: MemoryStore,
    hook: Box<SaveHook>,
}

impl StoreWithSaveHook {
    pub fn new(
        inner: MemoryStore,
        hook: impl for<'a> Fn(
            &'a str,
            &'a str,
            &'a [u8],
            Option<u64>,
        ) -> LocalBoxFuture<'a, Result<(), StoreError>>
        + 'static,
    ) -> Self {
        Self {
            inner,
            hook: Box::new(hook),
        }
    }
}

impl PrivateStore for StoreWithSaveHook {
    fn load<'a>(
        &'a self,
        scope: &'a str,
        doc: &'a str,
    ) -> LocalBoxFuture<'a, Result<Option<Stored>, StoreError>> {
        self.inner.load(scope, doc)
    }

    fn open_scope<'a>(&'a self, scope: &'a str) -> LocalBoxFuture<'a, Result<u64, StoreError>> {
        self.inner.open_scope(scope)
    }

    fn save<'a>(
        &'a self,
        scope: &'a str,
        incarnation: u64,
        doc: &'a str,
        bytes: &'a [u8],
        expected: Option<u64>,
    ) -> LocalBoxFuture<'a, Result<u64, StoreError>> {
        Box::pin(async move {
            (self.hook)(scope, doc, bytes, expected).await?;
            self.inner
                .save(scope, incarnation, doc, bytes, expected)
                .await
        })
    }

    fn list<'a>(&'a self, scope: &'a str) -> LocalBoxFuture<'a, Result<Vec<String>, StoreError>> {
        self.inner.list(scope)
    }

    fn delete<'a>(&'a self, scope: &'a str) -> LocalBoxFuture<'a, Result<(), StoreError>> {
        self.inner.delete(scope)
    }

    fn protect<'a>(&'a self, secret: &'a [u8]) -> LocalBoxFuture<'a, Result<Vec<u8>, StoreError>> {
        self.inner.protect(secret)
    }

    fn unprotect<'a>(
        &'a self,
        blob: &'a [u8],
    ) -> LocalBoxFuture<'a, Result<Zeroizing<Vec<u8>>, StoreError>> {
        self.inner.unprotect(blob)
    }
}

/// A new root of the space at `address`, made by `account_id`'s first
/// device `device` (bootstrapped on the spot), and its key as an accepted
/// creation leaves it: what a test device holds to read and write the
/// space without running a creation. Built with the protocol's own
/// builders.
pub fn fixture_space_key(
    device: &jazz_e2ee::protocol::account::build::LocalDevice,
    address: &jazz_e2ee::protocol::records::space::SpaceAddress,
    app_id: &jazz::app_id::AppId,
    environment: &str,
    account_id: &str,
) -> jazz_e2ee::protocol::content::HeldSpace {
    use jazz_e2ee::OsRandom;
    use jazz_e2ee::agility::MechanismConfig;
    use jazz_e2ee::protocol::account::build::{self, AccountWriter, RootAuthority};
    use jazz_e2ee::protocol::account::{
        AccountKeyEvidence, AccountReplay, PrivateAccountLedger, PublicAccountLedger,
        verify_private,
    };
    use jazz_e2ee::protocol::content::{CreationFate, HeldSpace};
    use jazz_e2ee::protocol::domain::AppDomain;
    use jazz_e2ee::protocol::space::AccountDirectory;
    use jazz_e2ee::protocol::space::build::{Author, SpaceWriter, space_root};
    use jazz_e2ee::protocol::{Accepted, Position};
    use jazz_e2ee::registry::Registry;

    let registry = Registry::builtin();
    let config = MechanismConfig::default();
    let domain =
        AppDomain::new(&app_id.as_object_id().uuid().to_string(), Some(environment)).unwrap();
    let mut random = OsRandom;
    let suite = registry.select(&config).unwrap();
    let writer = AccountWriter {
        account_secret_root_id: None,
        suite,
        registry: &registry,
        domain: &domain,
        account_id,
    };
    let mut public = PublicAccountLedger::new(account_id, Position(1));
    let mut private = PrivateAccountLedger::new(Position(1));
    private
        .requests
        .push(Accepted::new(Position(1), device.request()));
    public.keys.push(Accepted::new(
        Position(1),
        device.keys_row(&mut random).unwrap(),
    ));
    let permit = build::check_bootstrap(&writer, device, &public, &private).unwrap();
    let records =
        build::account_root(&writer, device, &permit, RootAuthority::App, &mut random).unwrap();
    public.through = Position(2);
    private.through = Position(2);
    private
        .identities
        .push(Accepted::new(Position(2), records.identity));
    public.roots.push(Accepted::new(Position(2), records.root));
    public
        .account_keys
        .push(Accepted::new(Position(2), records.account_key));
    let replay = AccountReplay::new(&public, &domain, &registry).unwrap();
    let state = replay.current().unwrap().unwrap();
    let evidence = verify_private(&replay, &state, &private).unwrap();
    let key = AccountKeyEvidence::new(&replay, &state, &evidence)
        .unwrap()
        .acquire(&device.id, std::slice::from_ref(&device.sealing))
        .unwrap();
    let ledgers = vec![public.clone()];
    let directory = AccountDirectory::new(&ledgers, &domain, &registry, Position(2)).unwrap();
    let author = Author::new(&directory, account_id, &key, device).unwrap();
    let space_writer = SpaceWriter {
        suite,
        registry: &registry,
        domain: &domain,
        account_id,
    };
    let root = space_root(&space_writer, address, &author, &mut random).unwrap();
    let mut held = HeldSpace::from_creation(&registry, &domain, &root, "creation").unwrap();
    held.settle(CreationFate::Accepted, Some(&root.root.id));
    held
}
