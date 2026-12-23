//! Edit metadata of rows: when and by whom each was created and last
//! updated, from Jazz's magic columns (`$createdAt`, `$createdBy`,
//! `$updatedAt`, `$updatedBy`).
//!
//! [`Query::with_metadata`] reads rows with theirs:
//!
//! ```ignore
//! // Vec<WithMetadata<Todo>>
//! let todos = jazz.all(todos::query().with_metadata()).await?;
//! for todo in &todos {
//!     println!("{} by {}", todo.title, todo.metadata.created_by.account.0);
//! }
//! ```
//!
//! [`created_at`](crate::created_at) and [`updated_at`](crate::updated_at)
//! filter and order rows; [`created_by`] and [`updated_by`] filter them by
//! author.

use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};

use jazz::account_registry::AccountId;
use jazz::query as q;
use jazz::tools::{ObjectId, Value};

use crate::error::Result;
use crate::include::Row;
use crate::query::{Condition, Query, literal};
use crate::table::Fields;
use crate::value::Timestamp;

/// Who wrote a row (TypeScript's `RowAuthor`): their Jazz account and, for
/// a backend sign-in, the identity `authenticate` returned (`subject` is
/// its `userId`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RowAuthor {
    /// The Jazz account.
    pub account: AccountId,
    /// The exact login, when the write came through one.
    pub identity: Option<AuthorIdentity>,
}

/// The login a row's author wrote through: the issuer and subject of their
/// sign-in.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AuthorIdentity {
    pub issuer: String,
    pub subject: String,
}

/// Edit metadata of a row: when and by whom it was created and last
/// updated.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Metadata {
    /// When the row was first created.
    pub created_at: Timestamp,
    /// Who created it.
    pub created_by: RowAuthor,
    /// When the row was last updated (its creation, if it never was).
    pub updated_at: Timestamp,
    /// Who last updated it.
    pub updated_by: RowAuthor,
}

/// The magic columns [`Metadata`] reads, in the order a query selects them.
pub(crate) const METADATA_COLUMNS: [&str; 4] =
    ["$createdAt", "$createdBy", "$updatedAt", "$updatedBy"];

impl Metadata {
    fn decode(fields: &mut Fields<'_>) -> Result<Self> {
        Ok(Self {
            created_at: fields.take("$createdAt")?,
            created_by: author(fields, "$createdBy")?,
            updated_at: fields.take("$updatedAt")?,
            updated_by: author(fields, "$updatedBy")?,
        })
    }
}

/// An author as the client delivers it: a row of the account and the
/// identity (a row of issuer and subject, or null).
fn author(fields: &mut Fields<'_>, name: &str) -> Result<RowAuthor> {
    let value = fields.take_value(name)?;
    let malformed =
        |value: &Value| fields.error(format!("column {name} holds {value:?}, not an author"));
    let Value::Row { values, .. } = &value else {
        return Err(malformed(&value));
    };
    let account = match values.first() {
        Some(Value::Uuid(account)) => AccountId(*account.uuid()),
        _ => return Err(malformed(&value)),
    };
    let identity = match values.get(1) {
        Some(Value::Null) | None => None,
        Some(Value::Row { values: parts, .. }) => match parts.as_slice() {
            [Value::Text(issuer), Value::Text(subject)] => Some(AuthorIdentity {
                issuer: issuer.clone(),
                subject: subject.clone(),
            }),
            _ => return Err(malformed(&value)),
        },
        Some(_) => return Err(malformed(&value)),
    };
    Ok(RowAuthor { account, identity })
}

/// A row with its edit metadata ([`Query::with_metadata`]). It derefs to
/// the row, so its columns read as on the row: `todo.title`,
/// `todo.metadata.created_at`.
#[derive(Debug, Clone, PartialEq)]
pub struct WithMetadata<R> {
    pub row: R,
    pub metadata: Metadata,
}

impl<R> WithMetadata<R> {
    /// The row, without its metadata.
    pub fn into_row(self) -> R {
        self.row
    }
}

impl<R> Deref for WithMetadata<R> {
    type Target = R;
    fn deref(&self) -> &R {
        &self.row
    }
}

impl<R> DerefMut for WithMetadata<R> {
    fn deref_mut(&mut self) -> &mut R {
        &mut self.row
    }
}

impl<R: Row> Row for WithMetadata<R> {
    type Table = R::Table;

    fn row_id(&self) -> ObjectId {
        self.row.row_id()
    }

    fn decode_fields(fields: &mut Fields<'_>) -> Result<Self> {
        let row = R::decode_fields(fields)?;
        Ok(Self {
            row,
            metadata: Metadata::decode(fields)?,
        })
    }

    fn value_names() -> Vec<String> {
        let mut names = R::value_names();
        names.extend(METADATA_COLUMNS.iter().map(|&name| name.to_owned()));
        names
    }
}

impl<T: Row> Query<T> {
    /// These rows, each with when and by whom it was created and last
    /// updated (TypeScript's `select("*", "$createdAt", "$createdBy", …)`).
    /// Call it last: after [`Query::select`] and [`Query::include`], which
    /// it keeps.
    ///
    /// ```ignore
    /// // Query<WithMetadata<Todo>>
    /// todos::query().order_by(created_at(), Order::Desc).with_metadata()
    /// ```
    pub fn with_metadata(self) -> Query<WithMetadata<T>> {
        Query::wrap(self.inner.select_also(METADATA_COLUMNS))
    }
}

/// Who created the row: filters rows by author. Not for ordering: the
/// engine doesn't order by authors.
pub fn created_by<T>() -> AuthorColumn<T> {
    AuthorColumn::new("$createdBy")
}

/// Who last updated the row: filters rows by author.
pub fn updated_by<T>() -> AuthorColumn<T> {
    AuthorColumn::new("$updatedBy")
}

/// An author column of `T` ([`created_by`], [`updated_by`]): conditions on
/// who wrote its rows.
#[derive(Debug)]
pub struct AuthorColumn<T> {
    name: &'static str,
    table: PhantomData<fn() -> T>,
}

impl<T> Clone for AuthorColumn<T> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<T> Copy for AuthorColumn<T> {}

impl<T> AuthorColumn<T> {
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            table: PhantomData,
        }
    }

    /// The magic column's name: `$createdBy` or `$updatedBy`.
    pub fn name(&self) -> &'static str {
        self.name
    }

    fn part(self, part: &str) -> q::Operand {
        q::col(format!("{}.{part}", self.name))
    }

    /// Written by `account`, through any of its logins (TypeScript's
    /// `{ $createdBy: session.user }`).
    pub fn eq(self, account: AccountId) -> Condition<T> {
        Condition::new(q::eq(self.part("account"), account_literal(account)))
    }

    /// Not written by `account`.
    pub fn ne(self, account: AccountId) -> Condition<T> {
        Condition::new(q::ne(self.part("account"), account_literal(account)))
    }

    /// Written by one of `accounts`.
    pub fn is_in(self, accounts: impl IntoIterator<Item = AccountId>) -> Condition<T> {
        Condition::new(q::in_list(
            self.part("account"),
            accounts.into_iter().map(account_literal),
        ))
    }

    /// Written through exactly this login (TypeScript's
    /// `{ "$createdBy.identity": session.identity }`).
    pub fn identity_eq(self, identity: &AuthorIdentity) -> Condition<T> {
        let text = |value: &str| literal(Value::Text(value.to_owned()));
        Condition::new(q::all_of([
            q::eq(self.part("identity.issuer"), text(&identity.issuer)),
            q::eq(self.part("identity.subject"), text(&identity.subject)),
        ]))
    }
}

fn account_literal(account: AccountId) -> q::Operand {
    literal(Value::Uuid(ObjectId::from_uuid(account.0)))
}
