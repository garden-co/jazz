//! Large-value transfer progress (SPEC 19.12): how far uploads and
//! downloads have got.

use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::Stream;
use jazz::db::TransferSubscription;
use jazz::tools::{JazzClient, ObjectId, TransactionId, TransferTarget};
use tokio::sync::mpsc;

pub use jazz::db::{TransferProgress, TransferState};

use crate::{Jazz, Result};

/// Unread reports one [`Transfers`] stream holds; past that, newer ones are
/// dropped for it.
const TRANSFERS_MAX: usize = 1024;

/// One transfer's progress: an upload, or a watched download
/// ([`Jazz::watch_download`]).
///
/// Serializes as `{"direction": "upload", "transaction": "<id>",
/// "totalBytes", "doneBytes", "state"}`, the transaction as
/// [`crate::MutationError`] names it, or `{"direction": "download",
/// "table", "id", "column", ...}`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct Transfer {
    #[serde(flatten)]
    pub of: TransferOf,
    #[serde(flatten)]
    pub progress: TransferProgress,
}

/// What a [`Transfer`] moves.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "direction", rename_all = "camelCase")]
#[non_exhaustive]
pub enum TransferOf {
    /// The upload of one write's large values.
    Upload {
        #[serde(serialize_with = "serialize_display")]
        transaction: TransactionId,
    },
    /// The download of a watched value.
    Download {
        table: String,
        #[serde(serialize_with = "serialize_display")]
        id: ObjectId,
        column: String,
    },
}

impl Transfer {
    /// The write an upload is for; `None` for a download.
    pub fn transaction(&self) -> Option<TransactionId> {
        match self.of {
            TransferOf::Upload { transaction } => Some(transaction),
            TransferOf::Download { .. } => None,
        }
    }
}

fn serialize_display<T: std::fmt::Display, S: serde::Serializer>(
    value: &T,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.collect_str(value)
}

fn transfers(named: &[(TransferTarget, TransferProgress)]) -> Vec<Transfer> {
    named
        .iter()
        .map(|(target, progress)| Transfer {
            of: match target.clone() {
                TransferTarget::Upload(transaction) => TransferOf::Upload { transaction },
                TransferTarget::Download { table, id, column } => {
                    TransferOf::Download { table, id, column }
                }
            },
            progress: *progress,
        })
        .collect()
}

/// The transfers whose progress changed, as [`Jazz::transfer_changes`]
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

    /// Watch the download of the large value in `column` of row `id`: its
    /// progress reaches [`Jazz::transfer_changes`] streams as chunks land
    /// (at most every 100 ms within a state), and [`Jazz::transfers`] lists
    /// it, until the returned [`DownloadWatch`] is dropped. `None` for a
    /// value held inline. Watching fetches nothing: reading the value (or
    /// keeping it offline) does.
    ///
    /// Refused with [`crate::Error::Unsupported`] on a handle acting for a
    /// user ([`Jazz::for_user`]).
    pub async fn watch_download(
        &self,
        table: &str,
        id: ObjectId,
        column: &str,
    ) -> Result<Option<DownloadWatch>> {
        self.refuse_for_user("watch_download")?;
        let (table, column) = (table.to_owned(), column.to_owned());
        let watch = self
            .with_client(move |client| async move {
                Ok(client.watch_download(&table, id, &column).await?)
            })
            .await?;
        Ok(watch.map(|watch| DownloadWatch {
            jazz: self.clone(),
            watch: Some(watch),
        }))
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

/// A [`Jazz::watch_download`] watch; dropping it stops the watch.
pub struct DownloadWatch {
    jazz: Jazz,
    watch: Option<jazz::db::DownloadWatch>,
}

impl Drop for DownloadWatch {
    fn drop(&mut self) {
        if let Some(watch) = self.watch.take() {
            self.jazz.fire(move |client: JazzClient| async move {
                client.unwatch_download(watch);
            });
        }
    }
}
