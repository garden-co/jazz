//! Subscriptions: a `Send` [`Stream`] of typed deltas.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures_core::Stream;
use jazz::db::ReadOpts;
use jazz::query::Query;
use jazz::tools::{
    JazzClient, JazzError, ObjectId, OrderedRowDelta, ResultKey, SubscriptionStream,
    SubscriptionStreamItem,
};
use tokio::sync::mpsc;

use crate::branch::BranchView;
use crate::error::{Error, Result};
use crate::handle::Jazz;
use crate::include::Row;
use crate::table::{self, Implementations, Table};
use crate::users::{self, ActsFor, SessionEnd};

/// A change to a subscribed query's rows. Apply its parts in order:
/// `removed`, then `updated`, then `added` (see [`Rows::apply`]).
///
/// Each part names the result it changes by its `key`. A row can be
/// several results: a history read has one per version of a row, and a
/// union one per arm that matches the row, all sharing the row's id.
#[derive(Debug, Clone, PartialEq)]
pub struct Delta<T> {
    pub removed: Vec<Removed>,
    pub updated: Vec<Updated<T>>,
    pub added: Vec<Added<T>>,
    /// The server has not yet confirmed what the query matches: the rows
    /// so far are local.
    pub pending: bool,
    /// The subscription fell too far behind to be told every change: this
    /// delta removes every row held and adds the current ones, standing
    /// for the changes it missed. [`Rows::apply`] handles it like any
    /// other.
    pub coalesced: bool,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Added<T> {
    /// The result this is.
    pub key: ResultKey,
    pub index: usize,
    pub row: T,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Updated<T> {
    /// The result that changed.
    pub key: ResultKey,
    pub id: ObjectId,
    pub old_index: usize,
    pub new_index: usize,
    /// The row's new value; `None` when it only moved.
    pub row: Option<T>,
    /// Per column named in [`crate::ReadOptions::splices`], the edits that
    /// turn the value the previous delta showed into this one, in order.
    /// A column without an entry has none to offer: read its new value.
    pub splices: Vec<(String, Vec<ValueSplice>)>,
}

/// One edit of a large value in a subscription update: replace `delete`
/// bytes at byte offset `at` with `insert` (UTF-8 for text). On a text
/// column `at` and `delete` are UTF-8 byte offsets, `str` indices, so
/// `value.replace_range(at..at + delete, insert)` applies it to a Rust
/// `String`. Text edits also carry the same edit in UTF-16 code units
/// (`at_utf16`, `delete_utf16`), for hosts whose strings count those
/// (Kotlin, JavaScript); Rust code doesn't need them.
pub use jazz::db::LargeValueDeltaSplice as ValueSplice;

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Removed {
    /// The result that went.
    pub key: ResultKey,
    pub id: ObjectId,
    pub index: usize,
}

/// A subscribed query's rows, kept in order by applying its deltas.
#[derive(Debug, Clone, PartialEq)]
pub struct Rows<T> {
    rows: Vec<T>,
    /// Each row's result, in the same order.
    keys: Vec<ResultKey>,
}

impl<T> Default for Rows<T> {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            keys: Vec::new(),
        }
    }
}

impl<T: Row> Rows<T> {
    pub fn apply(&mut self, delta: Delta<T>) {
        for removed in delta.removed {
            if let Some(at) = self.position(&removed.key) {
                self.rows.remove(at);
                self.keys.remove(at);
            }
        }
        for updated in delta.updated {
            let row = match (self.position(&updated.key), updated.row) {
                (Some(at), Some(row)) => {
                    self.rows.remove(at);
                    self.keys.remove(at);
                    row
                }
                (Some(at), None) => {
                    self.keys.remove(at);
                    self.rows.remove(at)
                }
                (None, Some(row)) => row,
                (None, None) => continue,
            };
            let at = updated.new_index.min(self.rows.len());
            self.rows.insert(at, row);
            self.keys.insert(at, updated.key);
        }
        for added in delta.added {
            let at = added.index.min(self.rows.len());
            self.rows.insert(at, added.row);
            self.keys.insert(at, added.key);
        }
    }

    fn position(&self, key: &ResultKey) -> Option<usize> {
        self.keys.iter().position(|held| held == key)
    }

    pub fn as_slice(&self) -> &[T] {
        &self.rows
    }

    pub fn into_vec(self) -> Vec<T> {
        self.rows
    }
}

/// A subscription's changes. It holds the app open while it lives, and
/// ends its query on the server when dropped.
pub struct Subscription<T> {
    receiver: mpsc::Receiver<Result<Delta<T>>>,
    _jazz: Jazz,
}

impl<T> Subscription<T> {
    pub(crate) fn new(receiver: mpsc::Receiver<Result<Delta<T>>>, jazz: Jazz) -> Self {
        Self {
            receiver,
            _jazz: jazz,
        }
    }
}

impl<T> Stream for Subscription<T> {
    type Item = Result<Delta<T>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.receiver.poll_recv(cx)
    }
}

/// Deltas a [`Subscription`] holds before its forwarder waits for the
/// subscriber to read.
pub(crate) const SUBSCRIPTION_ITEMS: usize = 16;

/// What a live read reads, and as whom.
pub(crate) struct LiveRead {
    pub(crate) query: Query,
    pub(crate) opts: ReadOpts,
    pub(crate) branch: Option<BranchView>,
    /// The user a trusted client reads as.
    pub(crate) user: Option<Arc<ActsFor>>,
}

impl LiveRead {
    async fn open(&self, client: JazzClient) -> Result<(SubscriptionStream, Option<SessionEnd>)> {
        let end = self.user.as_deref().and_then(users::session_end);
        let client = BranchView::scope(self.branch.as_ref(), client)?;
        let (query, opts) = (self.query.clone(), self.opts.clone());
        Ok((client.subscribe_with_opts(query, opts).await?, end))
    }

    /// Runs on the client's thread: opens the read on `client` and forwards
    /// its deltas, typed, until either side ends.
    pub(crate) async fn start<T: Row>(
        self,
        client: JazzClient,
        sender: mpsc::Sender<Result<Delta<T>>>,
        implementations: Implementations,
    ) -> Result<()> {
        let opened = self.open(client).await?;
        tokio::task::spawn_local(self.forward(opened, sender, implementations));
        Ok(())
    }

    async fn forward<T: Row>(
        self,
        (mut stream, mut end): (SubscriptionStream, Option<SessionEnd>),
        sender: mpsc::Sender<Result<Delta<T>>>,
        implementations: Implementations,
    ) {
        let mut delivered = false;
        loop {
            let item = tokio::select! {
                biased;
                () = sender.closed() => return,
                item = stream.next() => item,
                why = ended(&mut end) => {
                    // A newer sign-in only shared that session: its read
                    // starts over on its own, if it has shown nothing yet.
                    let again = match &self.user {
                        Some(user) if !delivered && users::moved_on(user) => {
                            match users::reopen(user).await {
                                Ok(client) => self.open(client).await,
                                Err(error) => Err(error),
                            }
                        }
                        _ => Err(JazzError::Connection(why.to_string()).into()),
                    };
                    match again {
                        Ok(opened) => (stream, end) = opened,
                        Err(error) => {
                            let _ = sender.send(Err(error)).await;
                            return;
                        }
                    }
                    continue;
                }
            };
            let delta = match item {
                None => return,
                Some(SubscriptionStreamItem::Delta(delta)) => typed::<T>(delta, &implementations),
                Some(SubscriptionStreamItem::Rejected { reason }) => {
                    Err(Error::Rejected(format!("{reason:?}")))
                }
            };
            let failed = delta.is_err();
            delivered = true;
            // Waits while the subscriber's stream is full: deltas then wait
            // in the core, which coalesces a backlog past its limit.
            if sender.send(delta).await.is_err() || failed {
                return;
            }
        }
    }
}

/// Why the session `end` watches ended, once it did.
async fn ended(end: &mut Option<SessionEnd>) -> Arc<str> {
    if let Some(end) = end
        && let Ok(why) = end.wait_for(Option::is_some).await
        && let Some(why) = why.clone()
    {
        return why;
    }
    // It closed while idle, or belongs to nobody's session.
    std::future::pending().await
}

fn row_id<T: Row>(key: &ResultKey) -> Result<ObjectId> {
    key.row_id().ok_or_else(|| Error::Decode {
        table: <T::Table as Table>::NAME,
        message: "a joined result is not a row".into(),
    })
}

fn typed<T: Row>(delta: OrderedRowDelta, implementations: &Implementations) -> Result<Delta<T>> {
    Ok(Delta {
        removed: delta
            .removed
            .into_iter()
            .map(|removed| {
                Ok(Removed {
                    id: row_id::<T>(&removed.id)?,
                    key: removed.id,
                    index: removed.index,
                })
            })
            .collect::<Result<_>>()?,
        updated: delta
            .updated
            .into_iter()
            .map(|updated| {
                let id = row_id::<T>(&updated.id)?;
                Ok(Updated {
                    key: updated.id,
                    id,
                    old_index: updated.old_index,
                    new_index: updated.new_index,
                    row: updated
                        .row
                        .map(|row| table::decode(id, row.fields, implementations))
                        .transpose()?,
                    splices: updated.splices,
                })
            })
            .collect::<Result<_>>()?,
        added: delta
            .added
            .into_iter()
            .map(|added| {
                Ok(Added {
                    index: added.index,
                    row: table::decode(row_id::<T>(&added.id)?, added.row.fields, implementations)?,
                    key: added.id,
                })
            })
            .collect::<Result<_>>()?,
        pending: delta.pending,
        coalesced: delta.coalesced,
    })
}
