//! Large-value transfer progress (SPEC 19.12): how far uploads and
//! downloads have got.

use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::Stream;
use jazz::db::TransferSubscription;
use jazz::tools::{JazzClient, ObjectId, TransactionId};
use tokio::sync::mpsc;

pub use jazz::db::{TransferProgress, TransferState};

use crate::{Jazz, Result};

/// Unread reports one [`Transfers`] stream holds; past that, newer ones are
/// dropped for it.
const TRANSFERS_MAX: usize = 1024;

/// One upload's progress.
///
/// Serializes as `{"transaction": "<id>", "totalBytes", "doneBytes",
/// "state"}`, the transaction as [`crate::MutationError`] names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Transfer {
    /// The commit whose large values upload.
    #[serde(serialize_with = "serialize_display")]
    pub transaction: TransactionId,
    #[serde(flatten)]
    pub progress: TransferProgress,
}

fn serialize_display<T: std::fmt::Display, S: serde::Serializer>(
    value: &T,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.collect_str(value)
}

fn transfers(named: &[(TransactionId, TransferProgress)]) -> Vec<Transfer> {
    named
        .iter()
        .map(|&(transaction, progress)| Transfer {
            transaction,
            progress,
        })
        .collect()
}

/// The uploads whose progress changed, as [`Jazz::transfer_changes`]
/// reports them. Dropping it stops the reports.
pub struct Transfers {
    receiver: mpsc::Receiver<Vec<Transfer>>,
    jazz: Jazz,
    subscription: Option<TransferSubscription>,
}

impl Stream for Transfers {
    type Item = Vec<Transfer>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.receiver.poll_recv(cx)
    }
}

impl Drop for Transfers {
    fn drop(&mut self) {
        let subscription = self.subscription.take();
        if let Some(subscription) = subscription {
            self.jazz.fire(move |client: JazzClient| async move {
                client.unsubscribe_transfers(subscription);
            });
        }
    }
}

impl Jazz {
    /// Every upload of large values under way, and the few that finished
    /// last, oldest first.
    ///
    /// Refused with [`crate::Error::Unsupported`] on a handle acting for a
    /// user ([`Jazz::for_user`]): the uploads are every user's.
    pub async fn transfers(&self) -> Result<Vec<Transfer>> {
        self.refuse_for_user("transfers")?;
        self.with_client(|client| async move { Ok(transfers(&client.transfers())) })
            .await
    }

    /// The uploads whose progress changed, as they change: each change of
    /// state at once, progress within a state at most every 100 ms. The
    /// stream holds up to 1024 unread reports; past that, newer ones are
    /// dropped for it. Read it, or drop it.
    ///
    /// Refused with [`crate::Error::Unsupported`] on a handle acting for a
    /// user ([`Jazz::for_user`]).
    pub async fn transfer_changes(&self) -> Result<Transfers> {
        self.refuse_for_user("transfer_changes")?;
        let (sender, receiver) = mpsc::channel(TRANSFERS_MAX);
        let subscription = self
            .with_client(move |client| async move {
                Ok(client.subscribe_transfers(move |named| {
                    let _ = sender.try_send(transfers(named));
                }))
            })
            .await?;
        Ok(Transfers {
            receiver,
            jazz: self.clone(),
            subscription: Some(subscription),
        })
    }

    /// How far the upload of one write's large values has got; `None` for
    /// a write without large values, or one finished long enough ago to be
    /// forgotten (the last 64 finished are kept).
    pub async fn transfer_progress(
        &self,
        transaction: TransactionId,
    ) -> Result<Option<TransferProgress>> {
        self.with_client(move |client| async move { Ok(client.transfer_progress(transaction)?) })
            .await
    }

    /// How much of the large value in `column` of row `id` this client
    /// holds, as a download's progress; `None` for a value held inline (or
    /// no value).
    ///
    /// Refused with [`crate::Error::Unsupported`] on a handle acting for a
    /// user ([`Jazz::for_user`]): the local store is every user's.
    pub async fn download_progress(
        &self,
        table: &str,
        id: ObjectId,
        column: &str,
    ) -> Result<Option<TransferProgress>> {
        self.refuse_for_user("download_progress")?;
        let (table, column) = (table.to_owned(), column.to_owned());
        self.with_client(move |client| async move {
            Ok(client.download_progress(&table, id, &column).await?)
        })
        .await
    }
}
