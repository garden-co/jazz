//! Permission advice: would the server allow this read or write? Asks the
//! authority without doing it, as TS's `canRead`, `canInsert`, `canUpdate`
//! and `canDelete` do.

use jazz::tools::{ObjectId, PermissionAdviceRequest, ReadTier};

pub use jazz::protocol::PermissionAdvice as Advice;

use crate::error::Result;
use crate::handle::Jazz;
use crate::query::Query;
use crate::table::{Insert, Table, Update};

impl Jazz {
    async fn advise(&self, request: PermissionAdviceRequest) -> Result<Advice> {
        self.with_client(move |client| async move { Ok(client.permission_advice(request).await?) })
            .await
    }

    /// The server is asked about the row this store holds. A user's
    /// (`for_user`) holds only what they read or wrote: load the row, and
    /// ask again. One the user may not read, or that doesn't exist, they may
    /// not write either.
    async fn advise_on<T: Table>(
        &self,
        id: ObjectId,
        request: PermissionAdviceRequest,
    ) -> Result<Advice> {
        let advice = self.advise(request.clone()).await?;
        if self.scope.is_none() || advice != Advice::Unknown {
            return Ok(advice);
        }
        let row = Query::<T>::all().id(id);
        if self.all_with(row, ReadTier::Remote).await.is_err() {
            return Ok(Advice::Unknown);
        }
        match self.advise(request).await? {
            Advice::Unknown if self.can_read::<T>(id).await? == Advice::Denied => {
                Ok(Advice::Denied)
            }
            advice => Ok(advice),
        }
    }

    /// Whether this user may read the row of `T` with this id.
    pub async fn can_read<T: Table>(&self, id: ObjectId) -> Result<Advice> {
        self.advise(PermissionAdviceRequest::Read {
            table: T::NAME.to_owned(),
            row: id,
        })
        .await
    }

    /// Whether this user may insert `new`.
    pub async fn can_insert<N: Insert>(&self, new: N) -> Result<Advice> {
        let values = new.into_cells(&self.info.implementations)?;
        self.advise(PermissionAdviceRequest::Insert {
            table: <N::Row as Table>::NAME.to_owned(),
            values,
        })
        .await
    }

    /// Whether this user may apply `update` to the row with this id.
    pub async fn can_update<U: Update>(&self, id: ObjectId, update: U) -> Result<Advice> {
        let values = update.into_cells(&self.info.implementations)?;
        self.advise_on::<U::Row>(
            id,
            PermissionAdviceRequest::Update {
                table: <U::Row as Table>::NAME.to_owned(),
                row: id,
                values,
            },
        )
        .await
    }

    /// Whether this user may delete the row of `T` with this id.
    pub async fn can_delete<T: Table>(&self, id: ObjectId) -> Result<Advice> {
        self.advise_on::<T>(
            id,
            PermissionAdviceRequest::Delete {
                table: T::NAME.to_owned(),
                row: id,
            },
        )
        .await
    }
}
