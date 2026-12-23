//! Transactions: writes that commit together, and reads that see the
//! transaction's snapshot.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::Future;
use std::rc::Rc;
use std::sync::Arc;

use jazz::db::RowWrite;
use jazz::tools::public_schema::E2eeDeclarations;
use jazz::tools::{JazzClient, JazzError, ObjectId, OpenTransactionId, ReadTier};

use futures_util::FutureExt as _;

use crate::AccountId;
use crate::error::Result;
use crate::handle::{Jazz, decode_result, insert, insert_preview};
use crate::include::Row;
use crate::members::{NewSpaceMember, SpaceMember, member_rows, require_space};
use crate::query::Query;
use crate::table::{Implementations, Insert, Table, Updatable, Update};

/// A transaction in progress, handed to [`Jazz::transaction`]'s closure.
///
/// Mergeable ([`Jazz::transaction`]) or serializable
/// ([`Jazz::serializable_transaction`]). Staged writes are not visible to reads outside it until it
/// commits. Clone it freely within the closure; it lives on the client's
/// thread, so it is not `Send`.
#[derive(Clone)]
pub struct Transaction {
    client: JazzClient,
    id: OpenTransactionId,
    wrote: Rc<Cell<bool>>,
    implementations: Implementations,
    declarations: Option<Arc<E2eeDeclarations>>,
    held: Rc<HeldWrites>,
}

/// The writes a transaction hasn't staged yet: one to a row this client
/// doesn't have, which is loaded first, and every write made after it, so
/// they are staged in the order they were made. Its next read, or its
/// commit, loads and stages them.
#[derive(Default)]
struct HeldWrites {
    queue: RefCell<VecDeque<HeldWrite>>,
    /// Held while one of the transaction's calls stages the queue.
    staging: futures_util::lock::Mutex<()>,
    /// Why a held write failed: nothing may be staged after it.
    failed: RefCell<Option<String>>,
}

struct HeldWrite {
    client: JazzClient,
    /// The row it needs, unless it only waits its turn.
    needs: Option<(RowWrite<'static>, &'static str, ObjectId)>,
    stage: Stage,
    explain: Explain,
}

/// The error a failed write of a row is reported as.
pub(crate) type Explain = fn(crate::Error, ObjectId) -> crate::Error;

fn as_it_is(error: crate::Error, _: ObjectId) -> crate::Error {
    error
}

/// Stages one write; again after the key of an encrypted space arrived.
pub(crate) type Stage = Box<dyn FnMut(&JazzClient) -> std::result::Result<(), JazzError>>;

impl Transaction {
    pub(crate) fn client(&self) -> &JazzClient {
        &self.client
    }

    /// This transaction, writing through `client` (the same transaction,
    /// scoped to a branch, say).
    pub(crate) fn with_client(&self, client: JazzClient) -> Transaction {
        Transaction {
            client,
            ..self.clone()
        }
    }

    pub(crate) fn implementations(&self) -> &Implementations {
        &self.implementations
    }

    /// Stages a write to row `id` of `table`: now if it can be, else once
    /// the row is loaded and the writes before it are staged.
    pub(crate) fn stage(
        &self,
        write: RowWrite<'static>,
        table: &'static str,
        id: ObjectId,
        mut stage: Stage,
        explain: Explain,
    ) -> Result<()> {
        self.ensure_staging()?;
        let first = self.held.queue.borrow().is_empty();
        if first && !self.client.can_load_row_to_write(write, table, id)? {
            stage(&self.client).map_err(|error| explain(error.into(), id))?;
        } else {
            self.hold(Some((write, table, id)), stage, explain);
        }
        self.wrote.set(true);
        Ok(())
    }

    fn hold(
        &self,
        needs: Option<(RowWrite<'static>, &'static str, ObjectId)>,
        stage: Stage,
        explain: Explain,
    ) {
        self.held.queue.borrow_mut().push_back(HeldWrite {
            client: self.client.clone(),
            needs,
            stage,
            explain,
        });
    }

    fn ensure_staging(&self) -> Result<()> {
        match &*self.held.failed.borrow() {
            Some(failure) => Err(crate::Error::Config(format!(
                "an earlier write of this transaction failed: {failure}"
            ))),
            None => Ok(()),
        }
    }

    /// Stages the writes held back so far, loading the rows they need. The
    /// first that fails ends the transaction: it can only roll back.
    pub(crate) async fn stage_held(&self) -> Result<()> {
        let _staging = self.held.staging.lock().await;
        self.ensure_staging()?;
        loop {
            // It stays queued until it is staged, so writes made meanwhile
            // queue behind it.
            let Some((client, needs)) = self
                .held
                .queue
                .borrow()
                .front()
                .map(|write| (write.client.clone(), write.needs))
            else {
                return Ok(());
            };
            let staged = async {
                if let Some((write, table, id)) = needs {
                    client.load_row_to_write(write, table, id).await?;
                }
                crate::encryption::with_key_wait(&client, || {
                    let mut queue = self.held.queue.borrow_mut();
                    let write = queue.front_mut().expect("only this call takes writes");
                    (write.stage)(&client)
                })
                .await
            }
            .await;
            let write = self.held.queue.borrow_mut().pop_front();
            if let Err(mut error) = staged {
                if let Some((write, (_, _, id))) = write.zip(needs) {
                    error = (write.explain)(error, id);
                }
                self.held.queue.borrow_mut().clear();
                *self.held.failed.borrow_mut() = Some(error.to_string());
                return Err(error);
            }
        }
    }

    /// Marks the transaction as having written, so it commits.
    pub(crate) fn wrote(&self) {
        self.wrote.set(true);
    }

    pub fn insert<N: Insert>(&self, new: N) -> Result<N::Row> {
        self.ensure_staging()?;
        if self.held.queue.borrow().is_empty() {
            let (row, _) = insert(&self.client, new, &self.implementations)?;
            self.wrote.set(true);
            return Ok(row);
        }
        let table = <N::Row as Table>::NAME;
        let cells = new.into_cells(&self.implementations)?;
        let id = ObjectId::new();
        let row = insert_preview::<N>(&self.client, id, &cells, &self.implementations)?;
        self.hold(
            None,
            Box::new(move |client| {
                client
                    .insert_with_id(table, *id.uuid(), cells.clone())
                    .map(drop)
            }),
            as_it_is,
        );
        self.wrote.set(true);
        Ok(row)
    }

    /// Stages an admission alongside the transaction's other writes. If the
    /// account is already a member, as the transaction sees the space (its
    /// own staged writes included), returns that member's existing row and
    /// stages nothing. Like [`Jazz::add_member`], it only sees memberships
    /// this client has synced. Calls in one transaction run one after another
    /// on the client, even when joined (`join!`), so adding the same account
    /// twice in a transaction stages one row.
    pub async fn add_member<T: Table>(
        &self,
        id: ObjectId,
        account: AccountId,
    ) -> Result<SpaceMember> {
        require_space(self.declarations.as_deref(), T::NAME)?;
        let scope_id = self.client.table_identity(T::NAME).await?;
        if let Some(existing) = self.one(member_rows(scope_id, id, account)).await? {
            return Ok(existing);
        }
        self.insert(NewSpaceMember {
            scope_id,
            identifier: id,
            account,
        })
    }

    pub fn update<U: Update>(&self, id: ObjectId, update: U) -> Result<()> {
        let table = <U::Row as Table>::NAME;
        let cells = update.into_cells(&self.implementations)?;
        self.stage(
            RowWrite::Update,
            table,
            id,
            Box::new(move |client| client.update(table, id, cells.clone()).map(drop)),
            as_it_is,
        )
    }

    /// Writes the row with this id, as [`Jazz::upsert`]; returns it as the
    /// transaction now sees it.
    pub async fn upsert<N: Insert>(&self, id: ObjectId, new: N) -> Result<N::Row>
    where
        N::Row: Updatable,
    {
        let table = <N::Row as Table>::NAME;
        let cells = new.into_cells(&self.implementations)?;
        self.stage_held().await?;
        crate::writes::load_for_upsert(&self.client, table, id, &cells).await?;
        self.client.upsert(table, *id.uuid(), cells)?;
        self.wrote.set(true);
        self.read_back(id).await
    }

    pub fn delete<T: Table>(&self, id: ObjectId) -> Result<()> {
        self.stage(
            RowWrite::Delete,
            T::NAME,
            id,
            Box::new(move |client| client.delete(T::NAME, id).map(drop)),
            as_it_is,
        )
    }

    /// Brings back a deleted row, as [`Jazz::restore`].
    pub async fn restore<T: Updatable>(&self, id: ObjectId) -> Result<T> {
        self.restore_cells(id, None).await
    }

    /// Brings back a deleted row with `new`'s values, as
    /// [`Jazz::restore_with`].
    pub async fn restore_with<N: Insert>(&self, id: ObjectId, new: N) -> Result<N::Row>
    where
        N::Row: Updatable,
    {
        let cells = new.into_cells(&self.implementations)?;
        self.restore_cells(id, Some(cells.into_iter().collect()))
            .await
    }

    async fn restore_cells<T: Updatable>(
        &self,
        id: ObjectId,
        cells: Option<Vec<(String, jazz::tools::Value)>>,
    ) -> Result<T> {
        self.stage_held().await?;
        self.client
            .load_row_to_write(RowWrite::Restore, T::NAME, id)
            .await?;
        self.client.restore(T::NAME, id, cells)?;
        self.wrote.set(true);
        self.read_back(id).await
    }

    pub(crate) async fn read_back<T: Table>(&self, id: ObjectId) -> Result<T> {
        self.get::<T>(id)
            .await?
            .ok_or_else(|| crate::Error::Decode {
                table: T::NAME,
                message: format!("row {} is not there after writing it", id.uuid()),
            })
    }

    /// Every row `query` matches, as the transaction sees them.
    pub async fn all<T: Row>(&self, query: Query<T>) -> Result<Vec<T>> {
        self.all_with(query, ReadTier::LocalFirst).await
    }

    pub(crate) async fn all_with<T: Row>(&self, query: Query<T>, tier: ReadTier) -> Result<Vec<T>> {
        self.stage_held().await?;
        let opts = crate::handle::read_opts(&query, tier);
        let rows = self
            .client
            .query_with_opts(query.into_untyped()?, opts)
            .await?;
        rows.into_iter()
            .map(|row| decode_result(row, &self.implementations))
            .collect()
    }

    pub async fn one<T: Row>(&self, query: Query<T>) -> Result<Option<T>> {
        Ok(self.all(query.limit(1)).await?.into_iter().next())
    }

    pub async fn get<T: Table>(&self, id: ObjectId) -> Result<Option<T>> {
        self.one(Query::<T>::all().id(id)).await
    }
}

impl Jazz {
    /// Runs `body` in a mergeable transaction, as TS's `transaction` does:
    /// its writes commit together, each merging with concurrent writes as a
    /// plain write does; its reads see local data with its own staged
    /// writes. It is committed if `body` returns `Ok` (and wrote anything),
    /// rolled back if it returns `Err`. On a [`Jazz::durable`] handle the
    /// call returns once the commit reached that tier. A body that panics
    /// rolls back and fails with [`crate::Error::Panicked`]. Dropping the
    /// returned future doesn't cancel the transaction: it runs to its end on
    /// the client's thread.
    ///
    /// ```ignore
    /// let moved = jazz.transaction(move |tx| async move {
    ///     let task = tx.get::<Task>(id).await?.ok_or(MyError::Gone)?;
    ///     tx.update(id, TaskUpdate { status: Some(next), ..Default::default() })?;
    ///     Ok(task)
    /// }).await?;
    /// ```
    pub async fn transaction<F, Fut, R>(&self, body: F) -> Result<R>
    where
        F: FnOnce(Transaction) -> Fut + Send + 'static,
        Fut: Future<Output = Result<R>> + 'static,
        R: Send + 'static,
    {
        self.run_transaction(true, false, body).await
    }

    /// Runs `body` in a serializable transaction, as TS's
    /// `serializableTransaction` does: its reads see the data as of its
    /// start, and the server applies its writes only if nothing it read or
    /// wrote changed in the meantime, refusing the commit otherwise.
    /// Otherwise as [`Jazz::transaction`].
    pub async fn serializable_transaction<F, Fut, R>(&self, body: F) -> Result<R>
    where
        F: FnOnce(Transaction) -> Fut + Send + 'static,
        Fut: Future<Output = Result<R>> + 'static,
        R: Send + 'static,
    {
        self.run_transaction(false, false, body).await
    }

    /// Commit a serializable transaction even when the only work is validating its reads.
    pub(crate) async fn serializable_transaction_validating_reads<F, Fut, R>(
        &self,
        body: F,
    ) -> Result<R>
    where
        F: FnOnce(Transaction) -> Fut + Send + 'static,
        Fut: Future<Output = Result<R>> + 'static,
        R: Send + 'static,
    {
        self.run_transaction(false, true, body).await
    }

    async fn run_transaction<F, Fut, R>(
        &self,
        mergeable: bool,
        commit_read_only: bool,
        body: F,
    ) -> Result<R>
    where
        F: FnOnce(Transaction) -> Fut + Send + 'static,
        Fut: Future<Output = Result<R>> + 'static,
        R: Send + 'static,
    {
        let implementations = self.info.implementations.clone();
        let declarations = self.info.declarations.clone();
        let settle = self.settler()?;
        self.with_client(move |client| async move {
            let open = if mergeable {
                client.begin_mergeable_transaction()?
            } else {
                client.begin_transaction()?
            };
            let transaction = Transaction {
                client: open.client().clone(),
                id: open.transaction_id(),
                wrote: Rc::new(Cell::new(false)),
                implementations,
                declarations,
                held: Rc::default(),
            };
            let wrote = transaction.wrote.clone();
            let scoped = transaction.client.clone();
            let id = transaction.id;
            // The body runs inside the guard, so a panic rolls back too.
            let outcome = std::panic::AssertUnwindSafe(async move {
                let result = body(transaction.clone()).await?;
                transaction.stage_held().await?;
                Ok(result)
            })
            .catch_unwind()
            .await
            .unwrap_or_else(|panic| {
                Err(crate::Error::Panicked(crate::handle::panic_message(
                    &*panic,
                )))
            });
            match outcome {
                Ok(result) if wrote.get() || commit_read_only => {
                    let committed = if commit_read_only {
                        scoped.commit_transaction_validating_reads(id)?
                    } else {
                        scoped.commit_transaction(id)?
                    };
                    settle.settle(&client, Some(committed)).await?;
                    Ok(result)
                }
                Ok(result) => {
                    scoped.rollback_transaction(id)?;
                    Ok(result)
                }
                Err(error) => {
                    // The body's error is the one to report; a rollback
                    // that fails too adds nothing the caller can act on.
                    let _ = scoped.rollback_transaction(id);
                    Err(error)
                }
            }
        })
        .await
    }
}

// Transactions opened with `begin_transaction`, parked on the client's
// thread between the calls made on them.
thread_local! {
    static OPEN: std::cell::RefCell<Parked> = Default::default();
}

/// The parked transactions, by key. The client's run loop rolls them back
/// before it closes the client ([`roll_back_parked`]); any still here when
/// the thread exits are forgotten, not dropped: the client they belong to
/// is gone by then, and dropping one touches thread-locals already torn
/// down, which aborts the process.
#[derive(Default)]
struct Parked(u64, std::collections::HashMap<u64, Transaction>);

impl Drop for Parked {
    fn drop(&mut self) {
        for transaction in std::mem::take(&mut self.1).into_values() {
            std::mem::forget(transaction);
        }
    }
}

/// Rolls back every parked transaction: run on the client's thread once no
/// job is left, before the client closes.
pub(crate) fn roll_back_parked() {
    let parked = OPEN.with(|open| std::mem::take(&mut open.borrow_mut().1));
    for (_, tx) in parked {
        let _ = tx.client.rollback_transaction(tx.id);
    }
}

/// A transaction opened with [`Jazz::begin_transaction`] (TS's
/// `beginTransaction`): `Send`, so it can be held across a request's
/// awaits, and driven call by call. Commit it with
/// [`OpenTransaction::commit`]; dropping it uncommitted rolls it back.
pub struct OpenTransaction {
    pub(crate) jazz: Jazz,
    key: u64,
    settle: crate::writes::Settler,
    finished: bool,
}

impl Jazz {
    /// Opens a mergeable transaction to drive call by call, as TS's
    /// `beginTransaction` does. [`Jazz::transaction`] is the closure form.
    pub async fn begin_transaction(&self) -> Result<OpenTransaction> {
        self.open_transaction(true).await
    }

    /// Opens a serializable transaction to drive call by call, as TS's
    /// `beginSerializableTransaction` does.
    pub async fn begin_serializable_transaction(&self) -> Result<OpenTransaction> {
        self.open_transaction(false).await
    }

    async fn open_transaction(&self, mergeable: bool) -> Result<OpenTransaction> {
        let settle = self.settler()?;
        let implementations = self.info.implementations.clone();
        let declarations = self.info.declarations.clone();
        let key = self
            .with_client(move |client| async move {
                let open = if mergeable {
                    client.begin_mergeable_transaction()?
                } else {
                    client.begin_transaction()?
                };
                let transaction = Transaction {
                    client: open.client().clone(),
                    id: open.transaction_id(),
                    wrote: Rc::new(Cell::new(false)),
                    implementations,
                    declarations,
                    held: Rc::default(),
                };
                Ok(OPEN.with(|open| {
                    let mut open = open.borrow_mut();
                    open.0 += 1;
                    let key = open.0;
                    open.1.insert(key, transaction);
                    key
                }))
            })
            .await?;
        Ok(OpenTransaction {
            jazz: self.clone(),
            key,
            settle,
            finished: false,
        })
    }
}

impl Jazz {
    /// Transactions opened with [`Jazz::begin_transaction`] and not yet
    /// committed or rolled back (for tests).
    #[doc(hidden)]
    pub async fn open_transactions(&self) -> Result<usize> {
        self.with_client(|_| async { Ok(OPEN.with(|open| open.borrow().1.len())) })
            .await
    }
}

fn parked(key: u64) -> Result<Transaction> {
    OPEN.with(|open| open.borrow().1.get(&key).cloned())
        .ok_or_else(|| {
            crate::Error::Config("the transaction is already committed or rolled back".into())
        })
}

impl OpenTransaction {
    pub(crate) async fn on<F, Fut, R>(&self, call: F) -> Result<R>
    where
        F: FnOnce(Transaction) -> Fut + Send + 'static,
        Fut: Future<Output = Result<R>> + 'static,
        R: Send + 'static,
    {
        let key = self.key;
        self.jazz
            .with_client(move |_| async move { call(parked(key)?).await })
            .await
    }

    /// Stages `write` before it returns, loading the row it needs: the
    /// caller awaits it, so it learns of a failure here.
    pub(crate) async fn on_staging<F>(&self, write: F) -> Result<()>
    where
        F: FnOnce(&Transaction) -> Result<()> + Send + 'static,
    {
        self.on(move |tx| async move {
            write(&tx)?;
            tx.stage_held().await
        })
        .await
    }

    pub async fn insert<N: Insert>(&self, new: N) -> Result<N::Row> {
        self.on(move |tx| async move { tx.insert(new) }).await
    }

    /// Stages an admission alongside the transaction's other writes, as
    /// [`Transaction::add_member`]: an existing member's row is returned,
    /// and joined adds of the same account in this transaction share one row.
    pub async fn add_member<T: Table>(
        &self,
        id: ObjectId,
        account: AccountId,
    ) -> Result<SpaceMember> {
        self.on(move |tx| async move { tx.add_member::<T>(id, account).await })
            .await
    }

    pub async fn update<U: Update>(&self, id: ObjectId, update: U) -> Result<()> {
        self.on_staging(move |tx| tx.update(id, update)).await
    }

    pub async fn upsert<N: Insert>(&self, id: ObjectId, new: N) -> Result<N::Row>
    where
        N::Row: Updatable,
    {
        self.on(move |tx| async move { tx.upsert(id, new).await })
            .await
    }

    pub async fn delete<T: Table>(&self, id: ObjectId) -> Result<()> {
        self.on_staging(move |tx| tx.delete::<T>(id)).await
    }

    pub async fn restore<T: Updatable>(&self, id: ObjectId) -> Result<T> {
        self.on(move |tx| async move { tx.restore::<T>(id).await })
            .await
    }

    /// Brings back a deleted row with `new`'s values. A restore replaces
    /// the whole row, so it takes the full insert, as TS's
    /// `restore(table, id, data)` does.
    pub async fn restore_with<N: Insert>(&self, id: ObjectId, new: N) -> Result<N::Row>
    where
        N::Row: Updatable,
    {
        self.on(move |tx| async move {
            let cells = new.into_cells(&tx.implementations)?;
            tx.restore_cells(id, Some(cells.into_iter().collect()))
                .await
        })
        .await
    }

    /// [`Jazz::edit_text`] staged in the transaction.
    pub async fn edit_text<T: Updatable, V: crate::TextColumn>(
        &self,
        id: ObjectId,
        column: crate::Column<T, V>,
        edited_from: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<()> {
        let (edited_from, text) = (edited_from.into(), text.into());
        self.on_staging(move |tx| tx.edit_text(id, column, edited_from, text))
            .await
    }

    /// [`Jazz::splice`] staged in the transaction, in the same units (UTF-8
    /// bytes on a text column).
    pub async fn splice<T: Updatable, V: crate::LargeColumn>(
        &self,
        id: ObjectId,
        column: crate::Column<T, V>,
        within: crate::Page,
        splices: Vec<crate::Splice>,
    ) -> Result<()> {
        self.on_staging(move |tx| tx.splice(id, column, within, splices))
            .await
    }

    /// [`Jazz::json_set`] staged in the transaction.
    pub async fn json_set<T: Table, V: crate::JsonColumn>(
        &self,
        id: ObjectId,
        column: crate::Column<T, V>,
        edits: impl IntoIterator<Item = (String, serde_json::Value)>,
    ) -> Result<()> {
        let edits: Vec<_> = edits.into_iter().collect();
        self.on_staging(move |tx| tx.json_set(id, column, edits))
            .await
    }

    pub async fn all<T: Table>(&self, query: Query<T>) -> Result<Vec<T>> {
        self.on(move |tx| async move { tx.all(query).await }).await
    }

    pub async fn one<T: Table>(&self, query: Query<T>) -> Result<Option<T>> {
        self.on(move |tx| async move { tx.one(query).await }).await
    }

    pub async fn get<T: Table>(&self, id: ObjectId) -> Result<Option<T>> {
        self.on(move |tx| async move { tx.get::<T>(id).await })
            .await
    }

    /// Commits it (if it wrote anything; otherwise there is nothing to
    /// commit). On a [`Jazz::durable`] handle, returns once the commit
    /// reached that tier.
    pub async fn commit(mut self) -> Result<()> {
        self.finished = true;
        let key = self.key;
        let settle = std::mem::replace(&mut self.settle, crate::writes::Settler::local());
        self.jazz
            .with_client(move |client| async move {
                let tx = OPEN
                    .with(|open| open.borrow_mut().1.remove(&key))
                    .ok_or_else(|| {
                        crate::Error::Config(
                            "the transaction is already committed or rolled back".into(),
                        )
                    })?;
                if let Err(error) = tx.stage_held().await {
                    let _ = tx.client.rollback_transaction(tx.id);
                    return Err(error);
                }
                if tx.wrote.get() {
                    let committed = tx.client.commit_transaction(tx.id)?;
                    settle.settle(&client, Some(committed)).await
                } else {
                    tx.client.rollback_transaction(tx.id)?;
                    Ok(())
                }
            })
            .await
    }

    /// Rolls it back: none of its writes apply.
    pub async fn rollback(mut self) -> Result<()> {
        self.finished = true;
        let key = self.key;
        self.jazz
            .with_client(move |_| async move {
                if let Some(tx) = OPEN.with(|open| open.borrow_mut().1.remove(&key)) {
                    tx.client.rollback_transaction(tx.id)?;
                }
                Ok(())
            })
            .await
    }
}

impl Drop for OpenTransaction {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let key = self.key;
        // Uncommitted: roll back, on the client's thread.
        self.jazz.fire(move |_| async move {
            if let Some(tx) = OPEN.with(|open| open.borrow_mut().1.remove(&key)) {
                let _ = tx.client.rollback_transaction(tx.id);
            }
        });
    }
}
