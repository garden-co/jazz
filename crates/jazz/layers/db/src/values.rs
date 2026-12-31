//! Jazz values in SQLite cells, the schema as SQLite sees it, and rows.

use crate::storage::SqlConnection;
use crate::storage::Storage;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::sync::Arc;

use crate::ids::RowUuid;
use crate::options::{Error, ErrorCode};
use crate::records::{OwnedRecord, RecordDescriptor, Value, ValueType};
use crate::result_tree::{ResultNode, ResultRelation};
use crate::schema::JazzSchema;
use crate::storage::Cell as ValueRef;
use crate::tools::{PolicyExpr, TablePolicies};
#[cfg(feature = "sqlite")]
use rusqlite::types::{ToSql, ToSqlOutput};

pub(crate) fn unsupported(what: impl std::fmt::Display) -> Error {
    Error::new(ErrorCode::Query, format!("{what} is not supported yet"))
}

pub(crate) fn query_error(what: impl std::fmt::Display) -> Error {
    Error::new(ErrorCode::Query, what.to_string())
}

pub(crate) fn storage(error: impl Into<crate::storage::SqlError>) -> Error {
    let error = error.into();
    #[cfg(all(feature = "read-pool", not(target_arch = "wasm32")))]
    if let crate::storage::SqlError::Backend {
        code: Some(code), ..
    } = &error
    {
        crate::db::read_pool::note_refused_write(*code);
    }
    // Only the large-value collation and functions interrupt a statement,
    // when a chunk it needs is not local (see `crate::large`).
    if matches!(error, crate::storage::SqlError::Backend { code: Some(code), .. } if code & 0xff == crate::storage::SQLITE_INTERRUPT)
    {
        return crate::large::missing();
    }
    Error::new(ErrorCode::Storage, error.to_string())
}

/// Open a tag-undo log for a scope opening on `conn` ([`close_tag_undo`]
/// closes it).
pub(crate) fn open_tag_undo(key: usize) {
    let _ = TAG_UNDO.try_with(|undo| undo.borrow_mut().entry(key).or_default().push(Vec::new()));
}

// Every access to `TAG_UNDO` and `ROLLBACKS` goes through `try_with`: a
// store can be dropped, and roll back and forget its logs, by another
// thread-local's destructor at thread exit (a host's queue of pending
// promises holding the store's last handle), after these are destroyed.
// A thread that is exiting has nothing left to undo or count.
thread_local! {
    /// By connection: each open savepoint's undo log, innermost last: the
    /// enum columns whose tags changed inside it, as they were before.
    static TAG_UNDO: RefCell<std::collections::HashMap<usize, Vec<Vec<(ColumnTags, EnumTags)>>>> =
        RefCell::default();
}

/// A store's key in [`TAG_UNDO`] ([`Storage::key`]).
fn undo_key<Driver: SqlConnection>(conn: &Storage<Driver>) -> usize {
    conn.key()
}

/// Drop `conn`'s undo logs as it closes: a savepoint left open dies with
/// it, and a later connection may get its handle's address.
pub(crate) fn forget_tag_undo<Driver: SqlConnection + Send>(conn: &Storage<Driver>) {
    let _ = TAG_UNDO.try_with(|undo| undo.borrow_mut().remove(&undo_key(conn)));
    let _ = ROLLBACKS.try_with(|rollbacks| rollbacks.borrow_mut().remove(&undo_key(conn)));
}

/// Whether `conn` holds Jazz table `name`, asked through
/// `pragma_table_list` ([`crate::schema_objects`]), which reads no stored row.
pub(crate) async fn has_jazz_table<Driver: SqlConnection>(
    conn: &Storage<Driver>,
    name: &'static str,
) -> Result<bool, Error> {
    crate::schema_objects::has_table(conn, name).await
}

thread_local! {
    /// By connection: how many times it rolled back a savepoint or a whole
    /// transaction. What a cache learned inside an open transaction holds
    /// while this count stays as it was.
    static ROLLBACKS: RefCell<std::collections::HashMap<usize, u64>> = RefCell::default();
}

/// How many rollbacks `conn` has seen (see [`ROLLBACKS`]); `u64::MAX`
/// once the thread is exiting (its count is gone), so a cache that noted
/// a real count before then no longer matches.
pub(crate) fn rollbacks<Driver: SqlConnection>(conn: &Storage<Driver>) -> u64 {
    ROLLBACKS
        .try_with(|rollbacks| {
            rollbacks
                .borrow()
                .get(&undo_key(conn))
                .copied()
                .unwrap_or(0)
        })
        .unwrap_or(u64::MAX)
}

/// Count a rollback on the connection whose [`rollback_key`] is `key`.
pub(crate) fn note_rollback(key: usize) {
    let _ = ROLLBACKS.try_with(|rollbacks| *rollbacks.borrow_mut().entry(key).or_default() += 1);
}

/// `conn`'s key for [`note_rollback`], for a hook that cannot borrow it.
pub(crate) fn rollback_key<Driver: SqlConnection + Send>(conn: &Storage<Driver>) -> usize {
    undo_key(conn)
}

/// Stored enum column `tags` is about to change on `conn`: the innermost
/// open savepoint logs how it was, once, to put back if it rolls back.
pub(crate) fn tags_changing<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    tags: &ColumnTags,
) {
    let _ = TAG_UNDO.try_with(|undo| {
        if let Some(frame) = undo
            .borrow_mut()
            .get_mut(&undo_key(conn))
            .and_then(|frames| frames.last_mut())
            && !frame.iter().any(|(logged, _)| Rc::ptr_eq(logged, tags))
        {
            frame.push((tags.clone(), tags.borrow().clone()));
        }
    });
}

/// Close `conn`'s innermost savepoint's undo log: kept, its entries join
/// the enclosing savepoint's (the outermost's are committed); rolled back,
/// its columns' tags are put back. `all` closes every open log (SQLite
/// rolled the whole transaction back).
pub(crate) fn close_tag_undo(key: usize, kept: bool, all: bool) {
    let _ = TAG_UNDO.try_with(|undo| {
        let mut undo = undo.borrow_mut();
        let Some(frames) = undo.get_mut(&key) else {
            return;
        };
        let count = if all { frames.len() } else { 1 };
        for _ in 0..count {
            let Some(frame) = frames.pop() else {
                break;
            };
            match (kept, frames.last_mut()) {
                (true, Some(parent)) => {
                    for (tags, before) in frame {
                        if !parent.iter().any(|(logged, _)| Rc::ptr_eq(logged, &tags)) {
                            parent.push((tags, before));
                        }
                    }
                }
                (true, None) => {}
                (false, _) => {
                    for (tags, before) in frame.into_iter().rev() {
                        *tags.borrow_mut() = before;
                        tags_changed();
                    }
                }
            }
        }
        if frames.is_empty() {
            undo.remove(&key);
        }
    });
}

/// One SQLite value, as bound or read. Text holds raw bytes, which SQLite
/// stores and compares without interpreting.
#[derive(Clone, Debug, PartialEq)]
pub enum Sql {
    Null,
    Integer(i64),
    Real(f64),
    Text(Vec<u8>),
    Blob(Vec<u8>),
}

impl Sql {
    /// The value as an in-process key: a type tag, then the payload (bytes
    /// as hex). Two values get the same key exactly when their `Debug`
    /// prints are equal (the form keys used before), without running the
    /// formatter: the tag keeps the variants apart, an integer prints in
    /// decimal, a real by its bits (shortest round-trip printing is
    /// injective on non-NaN reals, -0.0 included) and every NaN as one key,
    /// as `Debug` prints them all as `NaN` (SQLite stores none, see
    /// [`to_sql`]). Keys are compared and hashed in this process only.
    pub(crate) fn key(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let hex = |tag: char, bytes: &[u8]| {
            let mut out = String::with_capacity(1 + 2 * bytes.len());
            out.push(tag);
            for byte in bytes {
                out.push(char::from(HEX[usize::from(byte >> 4)]));
                out.push(char::from(HEX[usize::from(byte & 15)]));
            }
            out
        };
        match self {
            Sql::Null => "N".to_owned(),
            Sql::Integer(v) => format!("I{v}"),
            Sql::Real(v) if v.is_nan() => "RNaN".to_owned(),
            Sql::Real(v) => hex('R', &v.to_bits().to_be_bytes()),
            Sql::Text(bytes) => hex('T', bytes),
            Sql::Blob(bytes) => hex('B', bytes),
        }
    }

    pub(crate) fn as_ref(&self) -> ValueRef<'_> {
        match self {
            Sql::Null => ValueRef::Null,
            Sql::Integer(v) => ValueRef::Integer(*v),
            Sql::Real(v) => ValueRef::Real(*v),
            Sql::Text(v) => ValueRef::Text(v),
            Sql::Blob(v) => ValueRef::Blob(v),
        }
    }
}

impl Sql {
    /// The value as SQLite holds it, borrowed.
    pub(crate) fn as_value_ref(&self) -> ValueRef<'_> {
        self.as_ref()
    }
}

impl From<ValueRef<'_>> for Sql {
    fn from(value: ValueRef<'_>) -> Self {
        match value {
            ValueRef::Null => Sql::Null,
            ValueRef::Integer(v) => Sql::Integer(v),
            ValueRef::Real(v) => Sql::Real(v),
            ValueRef::Text(v) => Sql::Text(v.to_vec()),
            ValueRef::Blob(v) => Sql::Blob(v.to_vec()),
        }
    }
}

#[cfg(feature = "sqlite")]
impl ToSql for Sql {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::Borrowed(self.as_ref().into()))
    }
}

/// A Jazz value as a SQLite cell. `None` means "no SQL value": NaN, which
/// SQLite would silently store as NULL, so comparisons handle it before SQL.
pub(crate) fn to_sql(value: &Value) -> Result<Option<Sql>, Error> {
    Ok(Some(match value {
        Value::Nullable(None) => Sql::Null,
        Value::Nullable(Some(inner)) => return to_sql(inner),
        Value::U8(v) => Sql::Integer(*v as i64),
        Value::U16(v) => Sql::Integer(*v as i64),
        Value::U32(v) => Sql::Integer(*v as i64),
        // Timestamps are u64 ms; they fit i64 for any real date. A u64 above
        // i64::MAX would order wrongly; reject rather than wrap.
        Value::U64(v) | Value::U48(v) => {
            Sql::Integer(i64::try_from(*v).map_err(|_| unsupported("a u64 above i64::MAX"))?)
        }
        Value::I32(v) => Sql::Integer(*v as i64),
        Value::I64(v) => Sql::Integer(*v),
        Value::F64(v) if v.is_nan() => return Ok(None),
        Value::F64(v) => Sql::Real(*v),
        Value::Bool(v) => Sql::Integer(*v as i64),
        Value::String(v) => Sql::Text(v.as_bytes().to_vec()),
        Value::Bytes(v) => Sql::Blob(v.clone()),
        // A chunked cell names an epoch, which only a store has: descriptors
        // are stored through `Store::large_cell`.
        Value::Large(_) => return Err(unsupported("a large-value descriptor as a literal")),
        Value::Uuid(v) => Sql::Blob(v.as_bytes().to_vec()),
        Value::EnumTag(v) => Sql::Integer(*v as i64),
        Value::Array(items) => Sql::Text(array_json(items)?.to_string().into_bytes()),
        other => return Err(unsupported(format!("storing {other:?} in SQLite"))),
    }))
}

/// An array cell as JSON text, so plain SQLite reads it with `json_each`.
/// Elements are JSON scalars (uuids as their hyphenated strings, enum
/// tags as numbers) or nested arrays; equal arrays encode to equal text.
fn array_json(items: &[Value]) -> Result<serde_json::Value, Error> {
    items
        .iter()
        .map(element_json)
        .collect::<Result<Vec<_>, _>>()
        .map(serde_json::Value::Array)
}

fn element_json(item: &Value) -> Result<serde_json::Value, Error> {
    Ok(match item {
        Value::Nullable(None) => serde_json::Value::Null,
        Value::Nullable(Some(inner)) => element_json(inner)?,
        Value::U8(v) => (*v).into(),
        Value::U16(v) => (*v).into(),
        Value::U32(v) => (*v).into(),
        Value::U64(v) | Value::U48(v) => (*v).into(),
        Value::I32(v) => (*v).into(),
        Value::I64(v) => (*v).into(),
        Value::F64(v) => serde_json::Number::from_f64(*v)
            .ok_or_else(|| unsupported("storing NaN or infinity in an array"))?
            .into(),
        Value::Bool(v) => (*v).into(),
        Value::String(v) => v.clone().into(),
        Value::Uuid(v) => v.to_string().into(),
        Value::EnumTag(v) => (*v).into(),
        Value::Array(items) => array_json(items)?,
        other => {
            return Err(unsupported(format!(
                "storing {other:?} inside an array in SQLite"
            )));
        }
    })
}

/// A JSON array element back as a value of its declared type.
fn json_element(ty: &ValueType, json: &serde_json::Value) -> Option<Value> {
    use serde_json::Value as Json;
    Some(match (ty, json) {
        (ValueType::Nullable(_), Json::Null) => Value::Nullable(None),
        (ValueType::Nullable(inner), json) => {
            Value::Nullable(Some(Box::new(json_element(inner, json)?)))
        }
        (ValueType::U8, json) => Value::U8(json.as_u64()?.try_into().ok()?),
        (ValueType::U16, json) => Value::U16(json.as_u64()?.try_into().ok()?),
        (ValueType::U32, json) => Value::U32(json.as_u64()?.try_into().ok()?),
        (ValueType::U64, json) => Value::U64(json.as_u64()?),
        (ValueType::U48, json) => Value::U48(json.as_u64()?),
        (ValueType::I32, json) => Value::I32(json.as_i64()?.try_into().ok()?),
        (ValueType::I64, json) => Value::I64(json.as_i64()?),
        (ValueType::F64, json) => Value::F64(json.as_f64()?),
        (ValueType::Bool, Json::Bool(v)) => Value::Bool(*v),
        (ValueType::String, Json::String(v)) => Value::String(v.clone()),
        (ValueType::Uuid, Json::String(v)) => Value::Uuid(v.parse().ok()?),
        (ValueType::EnumTag(_), json) => Value::EnumTag(json.as_u64()?.try_into().ok()?),
        (ValueType::Array(element), Json::Array(items)) => Value::Array(
            items
                .iter()
                .map(|item| json_element(element, item))
                .collect::<Option<_>>()?,
        ),
        _ => return None,
    })
}

/// An array element bound for comparison with what `json_each` reads back
/// as its `value`: uuids are their hyphenated text there.
pub(crate) fn array_needle(sql: Sql) -> Sql {
    match sql {
        Sql::Blob(bytes) => match uuid::Uuid::from_slice(&bytes) {
            Ok(id) => Sql::Text(id.to_string().into_bytes()),
            Err(_) => Sql::Blob(bytes),
        },
        sql => sql,
    }
}

/// Decode column `column`'s cell (see [`cell_from_sql`]).
pub(crate) async fn column_from_sql(
    column: &Column,
    cell: ValueRef<'_>,
    chunks: &crate::large::Chunks,
) -> Result<Option<Value>, Error> {
    if matches!(cell, ValueRef::Null)
        && let Some(null) = column.null_cell()
    {
        return cell_from_sql(&column.ty, column.tags.as_ref(), null.as_ref(), chunks).await;
    }
    cell_from_sql(&column.ty, column.tags.as_ref(), cell, chunks).await
}

/// Decode a cell of type `ty`: an enum column's (with `tags`) as its
/// variant names, any other as [`from_sql`] does.
pub(crate) async fn cell_from_sql(
    ty: &ValueType,
    tags: Option<&ColumnTags>,
    cell: ValueRef<'_>,
    chunks: &crate::large::Chunks,
) -> Result<Option<Value>, Error> {
    match tags {
        Some(tags) => enum_value(&tags.borrow(), ty, cell),
        None => from_sql(ty, cell, chunks).await,
    }
}

/// Decode a SQLite cell by the column's declared type, reading a chunked
/// large value's chunks. `None` is a NULL in a non-nullable column, which
/// only an unwritten cell can hold.
async fn from_sql(
    ty: &ValueType,
    cell: ValueRef<'_>,
    chunks: &crate::large::Chunks,
) -> Result<Option<Value>, Error> {
    if let ValueType::Nullable(inner) = ty {
        return Ok(Some(match cell {
            ValueRef::Null => Value::Nullable(None),
            cell => Value::Nullable(Box::pin(from_sql(inner, cell, chunks)).await?.map(Box::new)),
        }));
    }
    match (ty, cell) {
        (ValueType::String, ValueRef::Text(_) | ValueRef::Integer(_)) => {
            return Ok(String::from_utf8(chunks.materialize(cell).await?)
                .ok()
                .map(Value::String));
        }
        (ValueType::Bytes, ValueRef::Blob(_) | ValueRef::Integer(_)) => {
            return Ok(Some(Value::Bytes(chunks.materialize(cell).await?)));
        }
        // An author record, read as a JSON array of its fields (see
        // `compile::column_sql`).
        (ValueType::Record(descriptor), ValueRef::Text(cell)) => {
            let json = serde_json::from_slice(cell)
                .map_err(|e| Error::new(ErrorCode::Storage, format!("record cell: {e}")))?;
            return Ok(json_record(descriptor, &json));
        }
        (ValueType::Array(_), ValueRef::Text(cell)) => {
            let json = serde_json::from_slice(cell)
                .map_err(|e| Error::new(ErrorCode::Storage, format!("array cell: {e}")))?;
            return Ok(json_element(ty, &json));
        }
        _ => {}
    }
    Ok(decode_fixed(ty, cell))
}

/// A record from a JSON array of its fields in descriptor order: strings,
/// uuids as hex, nulls, and nested records.
fn json_record(
    descriptor: &crate::records::RecordDescriptor,
    json: &serde_json::Value,
) -> Option<Value> {
    use serde_json::Value as Json;
    fn field(ty: &ValueType, json: &Json) -> Option<Value> {
        Some(match (ty, json) {
            (ValueType::Nullable(_), Json::Null) => Value::Nullable(None),
            (ValueType::Nullable(inner), json) => {
                Value::Nullable(Some(Box::new(field(inner, json)?)))
            }
            (ValueType::String, Json::String(v)) => Value::String(v.clone()),
            (ValueType::Uuid, Json::String(v)) => Value::Uuid(v.parse().ok()?),
            (ValueType::Record(descriptor), json) => json_record(descriptor, json)?,
            _ => return None,
        })
    }
    let Json::Array(items) = json else {
        return None;
    };
    let fields = descriptor.fields();
    if items.len() != fields.len() {
        return None;
    }
    let values = fields
        .iter()
        .zip(items)
        .map(|(f, item)| field(&f.value_type, item))
        .collect::<Option<Vec<_>>>()?;
    let raw = descriptor.create(&values).ok()?;
    Some(Value::Record(crate::records::OwnedRecord::new(
        raw,
        *descriptor,
    )))
}

fn decode_fixed(ty: &ValueType, cell: ValueRef<'_>) -> Option<Value> {
    let int = || cell.as_i64().ok();
    Some(match ty {
        ValueType::U8 => Value::U8(int()? as u8),
        ValueType::U16 => Value::U16(int()? as u16),
        ValueType::U32 => Value::U32(int()? as u32),
        ValueType::U64 => Value::U64(int()? as u64),
        ValueType::U48 => Value::U48(int()? as u64),
        ValueType::I32 => Value::I32(int()? as i32),
        ValueType::I64 => Value::I64(int()?),
        ValueType::F64 => Value::F64(match cell {
            ValueRef::Real(v) => v,
            ValueRef::Integer(v) => v as f64,
            _ => return None,
        }),
        ValueType::Bool => Value::Bool(int()? != 0),
        ValueType::Uuid => Value::Uuid(uuid::Uuid::from_slice(cell.as_blob().ok()?).ok()?),
        ValueType::EnumTag(_) => Value::EnumTag(int()? as u8),
        // A transaction id, `(time, node)`: history's `$transactionId`, read
        // as 8 big-endian bytes of time then the node's 16.
        ValueType::Tuple(members)
            if matches!(members.as_slice(), [ValueType::U64, ValueType::Uuid]) =>
        {
            let (time, node) = cell.as_blob().ok()?.split_first_chunk::<8>()?;
            Value::Tuple(vec![
                Value::U64(u64::from_be_bytes(*time)),
                Value::Uuid(uuid::Uuid::from_slice(node).ok()?),
            ])
        }
        _ => return None,
    })
}

/// What the name of an index over null defaults has after its table's (see
/// [`Table::null_read_indexes`]).
pub(crate) const NULL_READ_INDEX: &str = "__nx";

/// One application column.
#[derive(Clone, Debug)]
pub struct Column {
    /// The name this schema reads and writes it by.
    pub(crate) name: String,
    /// The stored column's name: the name it was created under. A rename
    /// lens changes `name` only, so every schema version reads one column.
    pub(crate) stored: String,
    pub(crate) ty: ValueType,
    pub(crate) default: Option<Value>,
    pub(crate) json: bool,
    /// How a column that holds JSON (a JSON column or an array of them)
    /// checks the values written to it; `None` for any other column.
    pub(crate) json_type: Option<Rc<JsonCheck>>,
    /// An enum column (or an array of enum values): the variants this
    /// schema declares. Its values are variant names everywhere above
    /// SQLite; its cells hold their tags (see [`EnumTags`]).
    pub(crate) variants: Option<Rc<[String]>>,
    /// The stored column's tags, shared by every schema storing it; set
    /// with `variants`.
    pub(crate) tags: Option<ColumnTags>,
    /// How concurrent writes to the column merge at the authority.
    pub(crate) merge: crate::schema::MergeStrategy,
    /// The merge-function version (`MERGE_FN`) a text-merging column merges
    /// with (SPEC 4 `INV-HIST-24`): its schema's pin, else 1. Unused for
    /// other strategies.
    pub(crate) merge_fn: u32,
    /// Where the default this version reads a stored null as is found, if
    /// it requires the column and a migration changed that (see
    /// [`crate::null_defaults`]); `None` in a schema named by stored names,
    /// which reads the null itself.
    pub(crate) null_reads: Option<crate::null_defaults::NullReads>,
    /// How a number written to the column reads, by the versions that
    /// declare it; `None` where none is known to (a reopened store's column
    /// before a version is taken into it).
    pub(crate) counting: Option<Counting>,
}

/// How a number written to a column reads. A counter write travels as the
/// change it makes and a plain write as the value itself, and nothing in
/// the write tells them apart, so it reads as its writer's version declares.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Counting {
    /// A value.
    Plain,
    /// A change (`MergeStrategy::Counter`).
    Changes,
    /// Versions disagree: only the writer's tells (see
    /// [`Schema::written_by`]).
    Disputed,
}

impl Column {
    /// The cell this version reads a stored null as, when it requires the
    /// column and a migration changed that.
    pub(crate) fn null_cell(&self) -> Option<Sql> {
        if self.nullable() {
            return None;
        }
        self.null_reads
            .as_ref()?
            .cell(&self.stored, self.tags.as_ref())
    }

    /// SQL reading `cell` (this column's) as this version does: a null as
    /// its default.
    pub(crate) fn read_sql(&self, cell: String) -> String {
        match self.null_cell().map(|null| sql_literal(Some(null))) {
            Some(Ok(null)) => format!("IFNULL({cell}, {null})"),
            // A default without a literal is refused when it is recorded.
            _ => cell,
        }
    }

    pub(crate) fn nullable(&self) -> bool {
        matches!(self.ty, ValueType::Nullable(_))
    }

    /// Take `other`'s merge setting into this stored column, where `other` is
    /// the same column as another version declares it. The versions' order
    /// never matters, so a reopened store, which starts from the column's
    /// name alone, ends where the live one was.
    ///
    /// For text and sets, a version that merges wins over one that does not,
    /// then Html over Markdown over Text, then the newer merge function:
    /// every version sends the whole value. Numbers are not alike (see
    /// [`Counting`]): the column counts only while every version declaring
    /// it does.
    ///
    /// `merges_text`: whether a text merge of `other`'s is taken.
    fn join_merge(&mut self, other: &Column, merges_text: bool) {
        use crate::schema::MergeStrategy::{Counter, GSet, Html, Lww, Markdown, Text};
        let rank = |column: &Column| {
            let strategy = match column.merge {
                Lww | Counter => return None,
                GSet | Text => 0,
                Markdown => 1,
                Html => 2,
            };
            Some((strategy, column.merge_fn))
        };
        if rank(other) > rank(self) && (merges_text || other.merge.text_format().is_none()) {
            self.merge = other.merge;
            self.merge_fn = other.merge_fn;
        }
        let counting = match (self.counting, other.counting) {
            (Some(ours), Some(theirs)) if ours != theirs => Some(Counting::Disputed),
            (ours, theirs) => ours.or(theirs),
        };
        self.count_as(counting);
    }

    /// Read a number written to the column as `counting` says.
    fn count_as(&mut self, counting: Option<Counting>) {
        use crate::schema::MergeStrategy::{Counter, Lww};
        self.counting = counting;
        match counting {
            Some(Counting::Changes) => self.merge = Counter,
            Some(Counting::Plain | Counting::Disputed) if self.merge == Counter => {
                self.merge = Lww;
            }
            _ => {}
        }
    }

    /// Whether a store keeps the column as `other`: its type, default,
    /// variants and how its writes merge.
    #[cfg(feature = "sqlite")]
    pub(crate) fn stored_alike(&self, other: &Column) -> bool {
        self.ty == other.ty
            && self.default == other.default
            && self.json == other.json
            && self.variants == other.variants
            && self.merge == other.merge
            && self.merge_fn == other.merge_fn
            && self.counting == other.counting
    }

    /// Whether the column holds a whole number.
    pub(crate) fn is_integer(&self) -> bool {
        let mut ty = &self.ty;
        while let ValueType::Nullable(inner) = ty {
            ty = inner;
        }
        matches!(
            ty,
            ValueType::U8
                | ValueType::U16
                | ValueType::U32
                | ValueType::U64
                | ValueType::I32
                | ValueType::I64
        )
    }

    /// Whether the column holds enum values.
    pub(crate) fn is_enum(&self) -> bool {
        self.variants.is_some()
    }

    /// The type the store records for the stored column
    /// (`_jazz_stored_columns`): an enum column's names are recorded as an
    /// enum, so a stored column never changes between text and enum cells.
    pub(crate) fn stored_type(&self) -> ValueType {
        fn mark(ty: &ValueType) -> ValueType {
            match ty {
                ValueType::Nullable(inner) => ValueType::Nullable(Box::new(mark(inner))),
                ValueType::Array(inner) => ValueType::Array(Box::new(mark(inner))),
                ValueType::String => ValueType::EnumTag(
                    crate::records::ScalarEnumSchema::new(ENUM_MARK, Vec::<String>::new())
                        .expect("an empty enum schema is valid"),
                ),
                other => other.clone(),
            }
        }
        if self.is_enum() {
            mark(&self.ty)
        } else {
            self.ty.clone()
        }
    }

    /// SQL reading this enum column's `cell` as its rank in this schema's
    /// declaration order, where that is not tag order (a schema other than
    /// the current one, see [`EnumTags`]); `None` where the cell itself
    /// sorts so. An array of enum values orders as its cell does.
    pub(crate) fn rank_sql(&self, cell: &str) -> Option<String> {
        let (Some(variants), Some(tags)) = (&self.variants, &self.tags) else {
            return None;
        };
        let tags = tags.borrow();
        (!is_array_type(&self.ty) && !tags.in_order(variants))
            .then(|| tags.rank_sql(variants, cell))
    }

    /// SQL reading a rank [`Self::rank_sql`] made back as this column's tag.
    pub(crate) fn unrank_sql(&self, rank: &str) -> String {
        match (&self.variants, &self.tags) {
            (Some(variants), Some(tags)) => tags.borrow().unrank_sql(variants, rank),
            _ => rank.to_owned(),
        }
    }

    /// `value` as this column's cell sorts in this schema's order: an enum
    /// variant as its rank where [`Self::rank_sql`] ranks, else the cell.
    pub(crate) fn order_cell(&self, value: &Value) -> Result<Option<Sql>, Error> {
        let (Some(variants), Some(tags)) = (&self.variants, &self.tags) else {
            return self.cell_sql(value);
        };
        let tags = tags.borrow();
        if is_array_type(&self.ty) || tags.in_order(variants) {
            return enum_cell(&tags, value);
        }
        let mut inner = value;
        while let Value::Nullable(Some(value)) = inner {
            inner = value;
        }
        match inner {
            Value::String(name) => Ok(tags.rank(variants, name).map(Sql::Integer)),
            _ => enum_cell(&tags, value),
        }
    }

    /// Variant `name`'s rank in this schema's declaration order.
    pub(crate) fn rank(&self, name: &str) -> Option<i64> {
        let (variants, tags) = (self.variants.as_ref()?, self.tags.as_ref()?);
        tags.borrow().rank(variants, name)
    }

    /// A value as the cell this column stores: an enum variant as its tag
    /// (see [`EnumTags`]). A name with no tag (only a filter's can lack
    /// one: writes intern theirs first) stays a name and matches no cell.
    pub(crate) fn cell_sql(&self, value: &Value) -> Result<Option<Sql>, Error> {
        match &self.tags {
            Some(tags) => enum_cell(&tags.borrow(), value),
            None => to_sql(value),
        }
    }
}

/// The name an enum column's recorded type carries (see
/// [`Column::stored_type`]).
const ENUM_MARK: &str = "jazz.enum";

/// Whether a recorded type ([`Column::stored_type`]) is an enum column's.
pub(crate) fn is_enum_type(ty: &ValueType) -> bool {
    match ty {
        ValueType::Nullable(inner) | ValueType::Array(inner) => is_enum_type(inner),
        ValueType::EnumTag(schema) => schema.name == ENUM_MARK,
        _ => false,
    }
}

/// Whether `ty` (or the type a nullable wraps) is an array.
pub(crate) fn is_array_type(ty: &ValueType) -> bool {
    match ty {
        ValueType::Nullable(inner) => is_array_type(inner),
        ValueType::Array(_) => true,
        _ => false,
    }
}

/// One stored enum column's tags: each variant name a version storing the
/// column declared, with the integer its cells store it as (SPEC 10.8).
///
/// Tags are a store's own, like interned strings: values travel and are
/// compared by name everywhere above SQLite, and no other store sees a
/// tag. A store gives each new variant the next tag when it admits a
/// version declaring it, and renumbers a column's tags when a schema made
/// current declares its variants in another order, so the current
/// schema's declaration order is tag order: its `ORDER BY` and ranges
/// use the raw cell (and its index). A schema declaring another order
/// reads cells through its rank ([`Self::rank_sql`]), unindexed. A
/// removed variant keeps its tag and sorts after every declared one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EnumTags {
    by_name: BTreeMap<String, i64>,
    by_tag: BTreeMap<i64, String>,
}

impl EnumTags {
    pub(crate) fn tag(&self, name: &str) -> Option<i64> {
        self.by_name.get(name).copied()
    }

    pub(crate) fn name(&self, tag: i64) -> Option<&str> {
        self.by_tag.get(&tag).map(String::as_str)
    }

    /// The tag the next new variant gets: tags are never reused.
    pub(crate) fn next(&self) -> i64 {
        self.by_tag.keys().next_back().map_or(0, |tag| tag + 1)
    }

    pub(crate) fn insert(&mut self, name: String, tag: i64) {
        tags_changed();
        self.by_tag.insert(tag, name.clone());
        self.by_name.insert(name, tag);
    }

    /// Every (tag, name), in tag order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (i64, &str)> {
        self.by_tag.iter().map(|(tag, name)| (*tag, name.as_str()))
    }

    /// Whether `declared` is in tag order: each variant's tag is its
    /// position, as the current schema's are.
    pub(crate) fn in_order(&self, declared: &[String]) -> bool {
        declared
            .iter()
            .enumerate()
            .all(|(at, name)| self.tag(name) == Some(at as i64))
    }

    /// Every tag in `declared`'s order: its declared variants', then every
    /// other tag's, in tag order. A tag's position is its rank.
    pub(crate) fn ranked(&self, declared: &[String]) -> Vec<i64> {
        let mut ranked: Vec<i64> = declared.iter().filter_map(|name| self.tag(name)).collect();
        let rest: Vec<i64> = self
            .by_tag
            .keys()
            .filter(|tag| !ranked.contains(tag))
            .copied()
            .collect();
        ranked.extend(rest);
        ranked
    }

    /// `name`'s rank in `declared`'s order (see [`Self::ranked`]).
    fn rank(&self, declared: &[String], name: &str) -> Option<i64> {
        let tag = self.tag(name)?;
        let ranked = self.ranked(declared);
        ranked.iter().position(|t| *t == tag).map(|at| at as i64)
    }

    /// SQL reading `cell` (this column's) as its rank in `declared`'s
    /// order. A tag interned after the SQL was built ranks after every
    /// other, by tag.
    fn rank_sql(&self, declared: &[String], cell: &str) -> String {
        let ranked = self.ranked(declared);
        let arms: String = ranked
            .iter()
            .enumerate()
            .map(|(rank, tag)| format!(" WHEN {tag} THEN {rank}"))
            .collect();
        format!("(CASE {cell}{arms} ELSE {cell} + {} END)", ranked.len())
    }

    /// SQL reading a rank ([`Self::rank_sql`]) back as its tag.
    fn unrank_sql(&self, declared: &[String], rank: &str) -> String {
        let ranked = self.ranked(declared);
        let arms: String = ranked
            .iter()
            .enumerate()
            .map(|(rank, tag)| format!(" WHEN {rank} THEN {tag}"))
            .collect();
        format!("(CASE {rank}{arms} ELSE {rank} - {} END)", ranked.len())
    }

    /// SQL reading `cell` (this column's) as its variant name: TEXT, as a
    /// string column reads.
    pub(crate) fn name_sql(&self, cell: &str) -> String {
        if self.by_tag.is_empty() {
            return cell.to_owned();
        }
        let arms: String = self
            .by_tag
            .iter()
            .map(|(tag, name)| format!(" WHEN {tag} THEN '{}'", name.replace('\'', "''")))
            .collect();
        format!("(CASE {cell}{arms} ELSE {cell} END)")
    }
}

/// A stored enum column's tags, shared by the schemas storing it.
pub type ColumnTags = Rc<RefCell<EnumTags>>;

thread_local! {
    /// Counts every change to enum tags made on this thread (a variant
    /// interned, a column renumbered, tags put back by a rollback or a
    /// restore). SQL compiled while the tags were different may bind a
    /// variant name as text where it now has a tag, or read cells through
    /// a stale `CASE`: a kept statement compiled at another epoch is
    /// compiled again.
    ///
    /// Per thread, not per process: a store's tags are [`ColumnTags`]
    /// (`Rc`), so they are changed and read only on the thread that holds
    /// the store, and that thread's counter sees every change to the tags
    /// a statement compiled there depends on. Stores on other threads do
    /// not move it.
    static TAG_EPOCH: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// This thread's [`TAG_EPOCH`].
pub(crate) fn tag_epoch() -> u64 {
    TAG_EPOCH.with(std::cell::Cell::get)
}

/// Note that enum tags of a store on this thread changed.
pub(crate) fn tags_changed() {
    TAG_EPOCH.with(|epoch| epoch.set(epoch.get().wrapping_add(1)));
}

/// Every stored enum column's tags on a store, by (stored table, stored
/// column). Schemas built for the store take their columns' entries from
/// it, so a tag the store interns reaches every schema at once.
///
/// A tag is in memory as soon as it is interned, and in the file once the
/// transaction interning it commits: every savepoint keeps an undo log of
/// the columns whose tags changed inside it ([`tags_changing`]), so rolling
/// it back puts their memory back too.
#[derive(Clone, Debug, Default)]
pub struct TagRegistry {
    map: Rc<RefCell<BTreeMap<(String, String), ColumnTags>>>,
    /// The store's null defaults, which its schemas read by as they do by
    /// its tags.
    null_defaults: crate::null_defaults::SharedNullDefaults,
}

impl TagRegistry {
    pub(crate) fn null_defaults(&self) -> &crate::null_defaults::SharedNullDefaults {
        &self.null_defaults
    }

    /// Stored column `column` of stored table `table`'s tags (none yet: an
    /// empty entry).
    pub(crate) fn column(&self, table: &str, column: &str) -> ColumnTags {
        self.map
            .borrow_mut()
            .entry((table.to_owned(), column.to_owned()))
            .or_default()
            .clone()
    }

    /// What every column's tags are now, and which entry holds them, to put
    /// back with [`Self::restore`].
    pub(crate) fn snapshot(&self) -> TagSnapshot {
        TagSnapshot(
            self.map
                .borrow()
                .iter()
                .map(|(key, tags)| (key.clone(), tags.clone(), tags.borrow().clone()))
                .collect(),
        )
    }

    /// Put the entries and their tags back as [`Self::snapshot`] took them.
    /// An entry made or moved since keeps no tags: a schema still holding
    /// it reads none it did not have.
    pub(crate) fn restore(&self, snapshot: TagSnapshot) {
        tags_changed();
        let mut map = self.map.borrow_mut();
        for tags in map.values() {
            if !snapshot.0.iter().any(|(_, kept, _)| Rc::ptr_eq(kept, tags)) {
                *tags.borrow_mut() = EnumTags::default();
            }
        }
        *map = snapshot
            .0
            .into_iter()
            .map(|(key, entry, tags)| {
                *entry.borrow_mut() = tags;
                (key, entry)
            })
            .collect();
    }
}

/// A [`TagRegistry`]'s entries and their tags at one point.
pub(crate) struct TagSnapshot(Vec<((String, String), ColumnTags, EnumTags)>);

/// The variant names an enum column's `value` holds.
pub(crate) fn enum_names(value: &Value) -> Vec<&str> {
    match value {
        Value::Nullable(Some(inner)) => enum_names(inner),
        Value::String(name) => vec![name.as_str()],
        Value::Array(items) => items.iter().flat_map(enum_names).collect(),
        _ => Vec::new(),
    }
}

/// `value` as an enum column's cell: a variant (also inside an array) as
/// its tag, or as its name where it has none (see [`Column::cell_sql`]).
pub(crate) fn enum_cell(tags: &EnumTags, value: &Value) -> Result<Option<Sql>, Error> {
    Ok(Some(match value {
        Value::Nullable(None) => Sql::Null,
        Value::Nullable(Some(inner)) => return enum_cell(tags, inner),
        Value::String(name) => match tags.tag(name) {
            Some(tag) => Sql::Integer(tag),
            None => Sql::Text(name.as_bytes().to_vec()),
        },
        Value::Array(items) => {
            let items = items
                .iter()
                .map(|item| enum_json(tags, item))
                .collect::<Result<Vec<_>, _>>()?;
            Sql::Text(serde_json::Value::Array(items).to_string().into_bytes())
        }
        other => return to_sql(other),
    }))
}

fn enum_json(tags: &EnumTags, item: &Value) -> Result<serde_json::Value, Error> {
    Ok(match item {
        Value::Nullable(None) => serde_json::Value::Null,
        Value::Nullable(Some(inner)) => enum_json(tags, inner)?,
        Value::String(name) => match tags.tag(name) {
            Some(tag) => tag.into(),
            None => name.clone().into(),
        },
        other => element_json(other)?,
    })
}

/// An enum column's cell back as its variant name (also inside an array).
fn enum_value(tags: &EnumTags, ty: &ValueType, cell: ValueRef<'_>) -> Result<Option<Value>, Error> {
    let unknown = |tag: i64| {
        Error::new(
            ErrorCode::Storage,
            format!("enum tag {tag} names no variant this store knows"),
        )
    };
    Ok(Some(match (ty, cell) {
        (ValueType::Nullable(_), ValueRef::Null) => Value::Nullable(None),
        (ValueType::Nullable(inner), cell) => {
            return Ok(enum_value(tags, inner, cell)?.map(|v| Value::Nullable(Some(Box::new(v)))));
        }
        (ValueType::String, ValueRef::Integer(tag)) => {
            Value::String(tags.name(tag).ok_or_else(|| unknown(tag))?.to_owned())
        }
        (ValueType::String, ValueRef::Text(name)) => match std::str::from_utf8(name) {
            Ok(name) => Value::String(name.to_owned()),
            Err(_) => return Ok(None),
        },
        (ValueType::Array(element), ValueRef::Text(cell)) => {
            let json: serde_json::Value = serde_json::from_slice(cell)
                .map_err(|e| Error::new(ErrorCode::Storage, format!("array cell: {e}")))?;
            let serde_json::Value::Array(items) = json else {
                return Ok(None);
            };
            fn item(
                tags: &EnumTags,
                ty: &ValueType,
                json: &serde_json::Value,
                unknown: &dyn Fn(i64) -> Error,
            ) -> Result<Option<Value>, Error> {
                Ok(Some(match (ty, json) {
                    (ValueType::Nullable(_), serde_json::Value::Null) => Value::Nullable(None),
                    (ValueType::Nullable(inner), json) => {
                        return Ok(item(tags, inner, json, unknown)?
                            .map(|v| Value::Nullable(Some(Box::new(v)))));
                    }
                    (ValueType::String, serde_json::Value::Number(tag)) => {
                        let Some(tag) = tag.as_i64() else {
                            return Ok(None);
                        };
                        Value::String(tags.name(tag).ok_or_else(|| unknown(tag))?.to_owned())
                    }
                    (ValueType::String, serde_json::Value::String(name)) => {
                        Value::String(name.clone())
                    }
                    _ => return Ok(None),
                }))
            }
            let mut values = Vec::with_capacity(items.len());
            for json in &items {
                let Some(value) = item(tags, element, json, &unknown)? else {
                    return Ok(None);
                };
                values.push(value);
            }
            Value::Array(values)
        }
        _ => return Ok(None),
    }))
}

/// One application table.
#[derive(Clone, Debug)]
pub struct Table {
    /// The name this schema reads and writes it by.
    pub(crate) name: String,
    /// The stored table's name: the name it was created under (see
    /// [`Column::stored`]). SQL and every table-keyed bookkeeping use it.
    pub(crate) stored: String,
    pub(crate) columns: Vec<Column>,
    pub(crate) references: BTreeMap<String, String>,
    pub(crate) policies: TablePolicies,
    pub(crate) indexes: Vec<Vec<String>>,
    /// Branch-key columns. A row's identity is `(id, branch key)`.
    pub(crate) branch_by: Vec<String>,
    /// The names `branch_by`'s columns are keyed by in a row's branch key,
    /// where those are not the names `branch_by` uses: a stored view's
    /// table keys rows by the names the app gives its branch columns, as
    /// every version does (a branch column is never renamed). Empty
    /// otherwise.
    pub(crate) branch_key_names: Vec<String>,
    /// Engine-maintained provenance columns (`$createdAt`, ...): kept on
    /// every row version, readable by name, never written by the app and
    /// not part of the default projection.
    pub(crate) provenance: Vec<Column>,
    /// How provenance is stored: authors as interned codes.
    pub(crate) stored_provenance: Vec<Column>,
    /// Whether this schema keeps only each row's latest version (SPEC 4
    /// §4.9). Only the owner's schema decides what a store prunes.
    pub(crate) latest_only: bool,
    /// Routing column in this view's names. Roots route by immutable row ID.
    pub(crate) partition_key: Option<String>,
}

/// Provenance as read. Timestamps are Unix ms (u64, as in Jazz). Authors
/// read whole (`$createdBy`: account and identity), by identity, or by
/// part, so policies and filters can compare `$createdBy.account`,
/// `$createdBy.identity.subject` and friends.
const PROVENANCE: [&str; 12] = [
    "$createdAt",
    "$updatedAt",
    "$createdBy",
    "$createdBy.account",
    "$createdBy.identity",
    "$createdBy.identity.issuer",
    "$createdBy.identity.subject",
    "$updatedBy",
    "$updatedBy.account",
    "$updatedBy.identity",
    "$updatedBy.identity.issuer",
    "$updatedBy.identity.subject",
];

/// The current deletion of a row, readable with `includeDeleted`: the
/// deleting version's update stamp, NULL for live and restored rows. Never
/// stored: a deleted row is its current version with [`STATE_DELETED`] set
/// in `_state`, and that version's update stamp is the deletion's.
const DELETION: [&str; 6] = [
    "$deletedAt",
    "$deletedBy",
    "$deletedBy.account",
    "$deletedBy.identity",
    "$deletedBy.identity.issuer",
    "$deletedBy.identity.subject",
];

/// `_state` bit: the version's commit wrote no content, only a delete, a
/// restore or a move. Clear on an ordinary write, so a live content
/// version stores 0. History reads list versions with it clear.
pub(crate) const STATE_NO_CONTENT: i64 = 1;
/// `_state` bit: the version is a tombstone. Live versions have it clear.
pub(crate) const STATE_DELETED: i64 = 2;
/// `_state` bit: the version is an authority text merge's write as its writer
/// sent it, superseded by the merged version at the same seq (SPEC 4
/// §4.3). Kept only in `__h`, at `_clock` = minus the version's own, as the
/// base of its writer's next chained write; never read as a version, so
/// every read of `__h` that is not by exact seq requires this bit clear.
pub(crate) const STATE_AS_SENT: i64 = 4;
/// `_state` bit: the version is an erased row's tombstone (SPEC 4 §4.11):
/// every cell is NULL, the row has no other version, and it is never
/// written again. Set only with [`STATE_DELETED`] and [`STATE_NO_CONTENT`].
pub(crate) const STATE_PURGED: i64 = 8;
/// `_state` bit: some superseded versions of the row were removed by a
/// history truncation (SPEC 4 §4.10). Set on the version the truncation
/// writes, and carried to every later version of the row, so a write over a
/// version the authority no longer holds is told from one over a version
/// that never existed.
pub(crate) const STATE_HISTORY_DROPPED: i64 = 16;

/// Whether `column` names deletion metadata (`$deletedAt`, `$deletedBy...`).
pub(crate) fn is_deletion(column: &str) -> bool {
    column == "$deletedAt" || column == "$deletedBy" || column.starts_with("$deletedBy.")
}

/// Provenance as stored: each author is one code into `_jazz_authors`
/// instead of its account and two strings on every row version.
const STORED_PROVENANCE: [&str; 4] = ["$createdAt", "$updatedAt", "$createdBy", "$updatedBy"];

/// An author as interned in `_jazz_authors`: account, issuer, subject.
pub(crate) type AuthorKey = (uuid::Uuid, String, String);

/// A writer's durable attribution. Every row author has an account (the
/// `$createdBy` record's `account` is not nullable); a writer without one
/// (the system, an accountless principal) is attributed to the reserved
/// system account, as Jazz attributes system writes.
pub(crate) fn author_key(author: &crate::ids::AuthorSubject) -> AuthorKey {
    let (issuer, subject) = author.principal_parts();
    let account = author
        .account_id()
        .unwrap_or(jazz_types::account_registry::SYSTEM_ACCOUNT_ID);
    (account.0, issuer, subject)
}

/// The stored author column and `_jazz_authors` field behind a readable
/// provenance column, e.g. `$createdBy.identity.subject` -> (`$createdBy`,
/// `subject`).
pub(crate) fn author_part(column: &str) -> Option<(&'static str, &'static str)> {
    Some(match column {
        "$createdBy.account" => ("$createdBy", "account"),
        "$createdBy.identity.issuer" => ("$createdBy", "issuer"),
        "$createdBy.identity.subject" => ("$createdBy", "subject"),
        "$updatedBy.account" => ("$updatedBy", "account"),
        "$updatedBy.identity.issuer" => ("$updatedBy", "issuer"),
        "$updatedBy.identity.subject" => ("$updatedBy", "subject"),
        "$deletedBy.account" => ("$deletedBy", "account"),
        "$deletedBy.identity.issuer" => ("$deletedBy", "issuer"),
        "$deletedBy.identity.subject" => ("$deletedBy", "subject"),
        _ => return None,
    })
}

/// The index on the stored creator code. A table has it when a policy
/// checked on its rows compares the creator's account for equality, which
/// then reads as a seek (see [`creator_checked`]).
pub(crate) const CREATOR_INDEX: [&str; 1] = ["$createdBy"];

/// The tables whose rows `policies` (table name -> its policies) check with
/// `$createdBy.account = <value>` or `$createdBy = session.user`: the
/// checks that compile to a seek on the creator code. A table's own
/// `using` clauses (read, update, delete) check its rows; an `EXISTS` in
/// any policy checks the rows of the table it names. Relation-form
/// policies (`ExistsRel`) are not followed: their creator checks scan.
/// Nor is a creator check under `NOT`: SQLite cannot seek a negated `IN`,
/// so the index would cost every write and serve no read.
pub(crate) fn creator_checked<'a>(
    policies: impl IntoIterator<Item = (&'a str, &'a TablePolicies)>,
) -> std::collections::BTreeSet<String> {
    fn walk(
        expr: &PolicyExpr,
        table: &str,
        own: bool,
        out: &mut std::collections::BTreeSet<String>,
    ) {
        match expr {
            PolicyExpr::Cmp {
                column,
                op: crate::tools::CmpOp::Eq,
                value,
            } if own && is_creator_seek(column, value) => {
                out.insert(table.to_owned());
            }
            PolicyExpr::Exists { table, condition } => walk(condition, table, true, out),
            PolicyExpr::And(parts) | PolicyExpr::Or(parts) => {
                for part in parts {
                    walk(part, table, own, out);
                }
            }
            PolicyExpr::Not(inner) => walk(inner, table, false, out),
            _ => {}
        }
    }
    let mut out = std::collections::BTreeSet::new();
    for (table, policies) in policies {
        for (expr, own) in [
            (&policies.select.using, true),
            (&policies.update.using, true),
            (&policies.delete.using, true),
            (&policies.insert.with_check, false),
            (&policies.update.with_check, false),
        ] {
            if let Some(expr) = expr {
                walk(expr, table, own, &mut out);
            }
        }
    }
    out
}

/// Whether `column = value` is one [`crate::compile`] reads as a seek on
/// the creator code: the account against a session value or a literal, or
/// the whole creator against `session.user`.
fn is_creator_seek(column: &str, value: &crate::tools::PolicyValue) -> bool {
    use crate::tools::PolicyValue;
    match (column, value) {
        ("$createdBy.account", PolicyValue::Literal(_)) => true,
        ("$createdBy.account", PolicyValue::SessionRef(path)) => {
            path.first().map(String::as_str) != Some("__jazz_outer_row")
        }
        ("$createdBy", PolicyValue::SessionRef(path)) => path == &["user"],
        _ => false,
    }
}

/// The stored author column behind a readable author record, and whether
/// it is the whole author (else its identity alone).
pub(crate) fn author_record(column: &str) -> Option<(&'static str, bool)> {
    Some(match column {
        "$createdBy" => ("$createdBy", true),
        "$createdBy.identity" => ("$createdBy", false),
        "$updatedBy" => ("$updatedBy", true),
        "$updatedBy.identity" => ("$updatedBy", false),
        "$deletedBy" => ("$deletedBy", true),
        "$deletedBy.identity" => ("$deletedBy", false),
        _ => return None,
    })
}

/// The create stamp an update stamp falls back to. A version written once
/// stores its update stamp as NULL instead of a copy of the create stamp.
pub(crate) fn elided_as(stored: &str) -> Option<&'static str> {
    match stored {
        "$updatedAt" => Some("$createdAt"),
        "$updatedBy" => Some("$createdBy"),
        _ => None,
    }
}

fn stored_provenance_columns() -> Vec<Column> {
    STORED_PROVENANCE
        .iter()
        .map(|name| Column {
            name: (*name).to_owned(),
            stored: (*name).to_owned(),
            ty: ValueType::Nullable(Box::new(ValueType::U64)),
            default: None,
            json: false,
            json_type: None,
            variants: None,
            tags: None,
            merge: Default::default(),
            merge_fn: 1,
            null_reads: None,
            counting: None,
        })
        .collect()
}

pub(crate) fn unwrap_nullable_type(ty: &ValueType) -> &ValueType {
    match ty {
        ValueType::Nullable(inner) => inner,
        ty => ty,
    }
}

/// A session claim as a value of type `ty`, for comparing it with a column
/// (or literal) of that type. One rule for every place a policy or query
/// compares a claim (plain and `EXISTS` policies, relation policies, query
/// predicates, fan-out pins), so they all grant the same rows.
///
/// A claim is JSON, so its type is only known from what it is compared
/// with: a UUID column reads a string as the UUID it spells, a text column
/// a UUID claim as its hyphenated text, and an Integer or BigInt column a
/// string as the integer it spells in canonical decimal (`"42"`, not
/// `"042"` or `"42.0"`; timestamps take numbers only). A claim the type cannot hold is `None`: it matches nothing.
/// Each claim converts to at most one value, so no claim matches a row it
/// does not name. Other types compare the claim as it is.
pub(crate) fn claim_as(ty: &ValueType, claim: Value) -> Option<Value> {
    let claim = match claim {
        Value::Nullable(None) => return None,
        Value::Nullable(Some(inner)) => *inner,
        claim => claim,
    };
    Some(match (unwrap_nullable_type(ty), claim) {
        (ValueType::Uuid, Value::String(text)) => Value::Uuid(text.parse().ok()?),
        (ValueType::Uuid, claim @ Value::Uuid(_)) => claim,
        (ValueType::Uuid, _) => return None,
        (ValueType::String, Value::Uuid(uuid)) => Value::String(uuid.to_string()),
        // Integer and BigInt columns; a timestamp (`U64`) never reads a
        // string as its milliseconds.
        (ValueType::I32 | ValueType::I64, Value::String(text)) => {
            let number: i64 = text.parse().ok()?;
            if number.to_string() != text {
                return None;
            }
            Value::I64(number)
        }
        (_, claim) => claim,
    })
}

/// [`claim_as`] for every element of an array claim, as an `IN` list
/// compares them with a column of type `ty`.
pub(crate) fn claims_as(ty: &ValueType, claim: Value) -> Vec<Value> {
    match claim {
        Value::Array(items) => items
            .into_iter()
            .filter_map(|item| claim_as(ty, item))
            .collect(),
        claim => claim_as(ty, claim).into_iter().collect(),
    }
}

/// The type of a row id.
static ROW_ID_TYPE: ValueType = ValueType::Uuid;

fn provenance_columns() -> Vec<Column> {
    PROVENANCE
        .iter()
        .chain(&DELETION)
        .map(|name| Column {
            name: (*name).to_owned(),
            stored: (*name).to_owned(),
            ty: ValueType::Nullable(Box::new(if name.ends_with("At") {
                ValueType::U64
            } else {
                unwrap_nullable_type(
                    crate::ids::AuthorSubject::metadata_type(name).expect("an author path"),
                )
                .clone()
            })),
            default: None,
            json: false,
            json_type: None,
            variants: None,
            tags: None,
            merge: Default::default(),
            merge_fn: 1,
            null_reads: None,
            counting: None,
        })
        .collect()
}

impl Table {
    /// The type of `name` (a row id is a UUID), or `None` for a column this
    /// table does not have.
    pub(crate) fn column_type(&self, name: &str) -> Option<&ValueType> {
        if name == "id" {
            return Some(&ROW_ID_TYPE);
        }
        self.column(name).map(|column| &column.ty)
    }

    /// A readable column: an application or provenance column.
    pub(crate) fn column(&self, name: &str) -> Option<&Column> {
        self.columns
            .iter()
            .chain(&self.provenance)
            .find(|column| column.name == name)
    }

    /// Every stored column: application columns, then stored provenance.
    pub(crate) fn stored(&self) -> impl Iterator<Item = &Column> {
        self.columns.iter().chain(&self.stored_provenance)
    }

    /// The application column stored as `stored`.
    pub(crate) fn by_stored_column(&self, stored: &str) -> Option<&Column> {
        self.columns.iter().find(|column| column.stored == stored)
    }

    /// The stored name of a readable column (`id` and provenance are
    /// stored by their own names).
    pub(crate) fn stored_name<'a>(&'a self, name: &'a str) -> &'a str {
        match self.columns.iter().find(|column| column.name == name) {
            Some(column) => &column.stored,
            None => name,
        }
    }

    /// An application or stored provenance column by its stored name.
    pub(crate) fn by_stored(&self, stored: &str) -> Option<&Column> {
        self.stored().find(|column| column.stored == stored)
    }

    /// This table as the store holds it: named by stored names throughout.
    pub(crate) fn physical(&self) -> Table {
        let mut table = self.clone();
        table.name = table.stored.clone();
        table.partition_key = self
            .partition_key
            .as_deref()
            .map(|name| self.stored_name(name).to_owned());
        table.indexes = self
            .indexes
            .iter()
            .map(|index| self.stored_index(index))
            .collect();
        for column in &mut table.columns {
            column.name = column.stored.clone();
            // The store holds the null itself.
            if column.null_cell().is_some() {
                column.ty = ValueType::Nullable(Box::new(column.ty.clone()));
            }
            column.null_reads = None;
        }
        table.branch_by = self
            .branch_by
            .iter()
            .map(|column| self.stored_name(column).to_owned())
            .collect();
        table
    }

    /// An index's key list by stored column names.
    fn stored_index(&self, index: &[String]) -> Vec<String> {
        index
            .iter()
            .map(|column| self.stored_name(column).to_owned())
            .collect()
    }

    pub(crate) fn has_column(&self, name: &str) -> bool {
        name == "id" || self.column(name).is_some()
    }

    /// Inherited checks use USING for a missing UPDATE WITH CHECK.
    pub(crate) fn inherited_clauses(
        &self,
        operation: crate::tools::Operation,
    ) -> impl Iterator<Item = Option<&PolicyExpr>> {
        let (clauses, count) = if operation == crate::tools::Operation::Update {
            let [using, check] = self.policies.inherited_clauses(operation);
            ([using, check.or(using)], 2)
        } else {
            ([self.policy(operation), None], 1)
        };
        clauses.into_iter().take(count)
    }

    /// The policy that gates `operation`, or `None` (deny).
    pub(crate) fn policy(&self, operation: crate::tools::Operation) -> Option<&PolicyExpr> {
        use crate::tools::Operation::*;
        let policy = match operation {
            Select => &self.policies.select,
            Insert => &self.policies.insert,
            Update => &self.policies.update,
            Delete => &self.policies.delete,
        };
        policy.using.as_ref().or(policy.with_check.as_ref())
    }
}

/// The schema as the SQLite engine sees it.
#[derive(Clone, Debug)]
pub struct Schema {
    pub(crate) tables: BTreeMap<String, Table>,
    pub(crate) jazz: JazzSchema,
    /// `jazz`'s version id.
    pub(crate) version: crate::ids::SchemaVersionId,
    /// The schema whose policies govern this one's tables, when they are
    /// another's: a sync session on an older version is checked against
    /// the current schema's policies, compiled under its names (tables
    /// match by stored name; see [`crate::compile::Ctx`]).
    pub(crate) policies_from: Option<std::rc::Rc<Schema>>,
    /// The published bundle whose policies this schema carries, when it
    /// is one's governing schema (see [`crate::catalogue`]): what a schema
    /// governed by it keeps through a reset, whatever is current.
    pub(crate) bundle: Option<crate::catalogue::BundleId>,
    /// Tables and columns are named by their stored names, as writes travel
    /// on the wire (see [`Schema::stored_view`]).
    pub(crate) stored_names: bool,
}

impl Schema {
    /// `jazz` as this store sees it, its enum columns taking their tags
    /// from `tags`.
    pub(crate) fn new(jazz: &JazzSchema, tags: &TagRegistry) -> Self {
        let mut schema = Self::unnamed(jazz);
        schema.attach_tags(tags);
        schema
    }

    fn unnamed(jazz: &JazzSchema) -> Self {
        let mut tables = BTreeMap::new();
        for table in jazz.tables() {
            let public = jazz
                .public_schema()
                .iter()
                .find(|(name, _)| name.as_str() == table.name)
                .map(|(_, public)| public);
            let columns = table
                .columns
                .iter()
                .map(|column| {
                    let declared = public.and_then(|public| {
                        public
                            .columns
                            .columns
                            .iter()
                            .find(|declared| declared.name_str() == column.name)
                    });
                    Column {
                        name: column.name.clone(),
                        stored: column.name.clone(),
                        ty: column.column_type.clone(),
                        default: column.default.clone(),
                        json: column.large_value_kind
                            == crate::schema::LargeValueSemanticKind::Json,
                        json_type: declared
                            .filter(|declared| holds_json(&declared.column_type))
                            .map(|declared| Rc::new(JsonCheck::new(declared.column_type.clone()))),
                        variants: declared
                            .and_then(|declared| enum_variants(&declared.column_type))
                            .map(Rc::from),
                        tags: None,
                        merge: table
                            .merge_strategies
                            .get(&column.name)
                            .copied()
                            .unwrap_or_default(),
                        merge_fn: table.effective_merge_fn(&column.name).unwrap_or(1),
                        null_reads: None,
                        counting: Some(match table.merge_strategies.get(&column.name) {
                            Some(crate::schema::MergeStrategy::Counter) => Counting::Changes,
                            _ => Counting::Plain,
                        }),
                    }
                })
                .collect();
            let mut indexes: Vec<Vec<String>> = table
                .references
                .keys()
                .chain(table.indexed_columns.iter())
                .map(|column| vec![column.clone()])
                .collect();
            indexes.extend(table.composite_indexes.iter().cloned());
            indexes.sort();
            indexes.dedup();
            // An index that leads another serves no read the longer one
            // cannot, and costs every write a second entry.
            let all = indexes.clone();
            indexes.retain(|index| {
                !all.iter()
                    .any(|other| other.len() > index.len() && other.starts_with(index))
            });
            tables.insert(
                table.name.clone(),
                Table {
                    name: table.name.clone(),
                    stored: table.name.clone(),
                    columns,
                    references: table.references.clone(),
                    policies: public
                        .map(|public| public.policies.clone())
                        .unwrap_or_default(),
                    indexes,
                    branch_by: table.branch_by.clone(),
                    branch_key_names: Vec::new(),
                    provenance: provenance_columns(),
                    stored_provenance: stored_provenance_columns(),
                    partition_key: match &table.sharding {
                        Some(jazz_model::schema::ShardingRule::Routed { column, .. }) => {
                            Some(column.clone())
                        }
                        _ => None,
                    },
                    latest_only: table.history == jazz_model::schema::HistoryRetention::Latest,
                },
            );
        }
        Self {
            tables,
            jazz: jazz.clone(),
            version: jazz.version_id(),
            policies_from: None,
            bundle: None,
            stored_names: false,
        }
    }

    pub(crate) fn table(&self, name: &str) -> Result<&Table, Error> {
        self.tables
            .get(name)
            .ok_or_else(|| query_error(format!("unknown table {name}")))
    }

    /// DDL for a fresh store. Columns are declared without a type so SQLite
    /// keeps every value's storage class as bound (no affinity coercion).
    pub(crate) fn ddl(&self) -> String {
        self.tables.values().map(Table::ddl).collect()
    }

    /// `jazz` with each table and column stored under the name `names`
    /// gives it; ones `names` does not list are stored by their own names.
    pub(crate) fn stored_as(jazz: &JazzSchema, names: &StoredNames, tags: &TagRegistry) -> Self {
        let mut schema = Self::unnamed(jazz);
        for table in schema.tables.values_mut() {
            let Some((stored, columns)) = names.tables.get(&table.name) else {
                continue;
            };
            table.stored = stored.clone();
            for column in &mut table.columns {
                if let Some(stored) = columns.get(&column.name) {
                    column.stored = stored.clone();
                }
            }
        }
        schema.attach_tags(tags);
        schema
    }

    /// Give each enum column its stored column's tags, and each column the
    /// store's null defaults.
    pub(crate) fn attach_tags(&mut self, tags: &TagRegistry) {
        for table in self.tables.values_mut() {
            let null_reads = crate::null_defaults::NullReads {
                defaults: tags.null_defaults().clone(),
                version: self.version,
                table: Rc::from(table.stored.as_str()),
            };
            for column in &mut table.columns {
                column.null_reads = Some(null_reads.clone());
                if column.is_enum() {
                    column.tags = Some(tags.column(&table.stored, &column.stored));
                }
            }
        }
    }

    /// Where this schema stores each of its tables and columns.
    pub(crate) fn names(&self) -> StoredNames {
        StoredNames {
            tables: self
                .tables
                .values()
                .map(|table| {
                    let columns = table
                        .columns
                        .iter()
                        .map(|column| (column.name.clone(), column.stored.clone()))
                        .collect();
                    (table.name.clone(), (table.stored.clone(), columns))
                })
                .collect(),
        }
    }

    /// `self` governed by `current`'s policies: each table takes the
    /// policies of `current`'s table with the same stored name (none, so
    /// deny, when `current` no longer has it).
    pub(crate) fn with_policies_of(mut self, current: std::rc::Rc<Schema>) -> Self {
        for table in self.tables.values_mut() {
            table.policies = current
                .by_stored(&table.stored)
                .map(|table| table.policies.clone())
                .unwrap_or_default();
        }
        self.policies_from = Some(current);
        self
    }

    /// `self` (a [`Schema::stored_view`]) as the writes of a `version`
    /// session read, or `None` when it already reads them so: each enum
    /// column declares the variants `version` declares for the same stored
    /// column, and a number versions disagree on is a change or a value as
    /// `version` declares it. The stored view takes its variants from the
    /// current schema, but a session writes under its own version (a deploy
    /// admits versions without making them current): one that adds a variant
    /// may write it, one that lacks it may not. A disputed number `version`
    /// does not declare stays so, and its updates are refused.
    pub(crate) fn written_by(&self, version: &Schema) -> Option<Self> {
        let differs = |stored: &Column, column: &Column| {
            (column.variants.is_some() && stored.variants != column.variants)
                || (stored.counting == Some(Counting::Disputed) && column.counting.is_some())
        };
        let stored_column = |view: &Self, table: &Table, column: &Column| {
            view.tables
                .get(&table.stored)?
                .columns
                .iter()
                .position(|candidate| candidate.stored == column.stored)
        };
        let mut view: Option<Self> = None;
        for table in version.tables.values() {
            for column in &table.columns {
                let Some(at) = stored_column(self, table, column) else {
                    continue;
                };
                if !differs(&self.tables[&table.stored].columns[at], column) {
                    continue;
                }
                let view = view.get_or_insert_with(|| self.clone());
                let table = view.tables.get_mut(&table.stored).expect("the same tables");
                let stored = &mut table.columns[at];
                if column.variants.is_some() {
                    stored.variants = column.variants.clone();
                }
                if stored.counting == Some(Counting::Disputed) {
                    stored.count_as(column.counting);
                }
            }
        }
        view
    }

    /// `current` named by stored names, the names writes travel by: each
    /// table and column takes its stored name, and each table also holds
    /// the stored columns only other admitted versions name (`physical`'s,
    /// nullable and without a default), so a write made through any
    /// version applies without knowing which. Tables only other versions
    /// hold are kept as stored. Governed by `current`'s policies.
    ///
    /// `latest_only`: the stored tables some admitted version keeps only the
    /// latest version of. No text merges in them (their writes are blind,
    /// SPEC 4 §4.9) and they hold no chunked value, which a text-merging
    /// column makes of far shorter texts, so another version's text merge
    /// does not reach their columns.
    pub(crate) fn stored_view(
        current: &std::rc::Rc<Schema>,
        physical: &Schema,
        latest_only: &BTreeSet<String>,
    ) -> Self {
        let other_versions_column = |table: &str, column: &Column| {
            let mut column = other_versions_column(column);
            if column.merge.text_format().is_some() && latest_only.contains(table) {
                column.merge = Default::default();
            }
            column
        };
        let mut tables = BTreeMap::new();
        for table in current.tables.values() {
            let mut view = table.physical();
            view.branch_key_names = table.branch_by.clone();
            view.references = table
                .references
                .iter()
                .map(|(column, target)| {
                    let target = current
                        .tables
                        .get(target)
                        .map_or_else(|| target.clone(), |target| target.stored.clone());
                    (table.stored_name(column).to_owned(), target)
                })
                .collect();
            if let Some(stored) = physical.tables.get(&table.stored) {
                for column in &mut view.columns {
                    let Some(stored) = stored.column(&column.stored) else {
                        continue;
                    };
                    // A merge any admitted version declares applies, and so
                    // does how numbers read, though the current one, a server
                    // core's genesis say, was made before it.
                    column.join_merge(stored, !latest_only.contains(&table.stored));
                    // A column a lens added keeps the lens's default in the
                    // store (its DDL default), though the schema declares
                    // none.
                    if column.default.is_none() {
                        column.default = stored.default.clone();
                    }
                }
                for column in &stored.columns {
                    if view.columns.iter().all(|c| c.stored != column.stored) {
                        view.columns
                            .push(other_versions_column(&table.stored, column));
                    }
                }
            }
            tables.insert(view.name.clone(), view);
        }
        for (name, table) in &physical.tables {
            if !tables.contains_key(name) {
                let mut table = table.clone();
                for column in &mut table.columns {
                    *column = other_versions_column(name, column);
                }
                tables.insert(name.clone(), table);
            }
        }
        Self {
            tables,
            jazz: current.jazz.clone(),
            version: current.version,
            policies_from: None,
            bundle: None,
            stored_names: true,
        }
        .with_policies_of(current.clone())
    }

    /// The schema whose names this schema's policies use.
    pub(crate) fn policy_schema(&self) -> &Schema {
        self.policies_from.as_deref().unwrap_or(self)
    }

    /// The table stored as `stored`.
    pub(crate) fn by_stored(&self, stored: &str) -> Option<&Table> {
        match self.tables.get(stored) {
            Some(table) if table.stored == stored => Some(table),
            _ => self.tables.values().find(|table| table.stored == stored),
        }
    }

    /// The stored name of table `name`.
    pub(crate) fn stored_table(&self, name: &str) -> Result<&str, Error> {
        Ok(&self.table(name)?.stored)
    }

    /// The physical store for `self` plus `other`: tables and columns are
    /// unioned by their stored names, so every schema view reads and writes
    /// one set of rows. `self` is keyed and named by stored names. Returns
    /// the DDL that brings an existing store up to the union: new tables,
    /// `ADD COLUMN ... DEFAULT` for new columns (an O(1) schema change; old
    /// rows read the default without being rewritten) and new indexes.
    pub(crate) fn union(&mut self, other: &Schema) -> Result<String, Error> {
        let mut ddl = String::new();
        self.union_into(other, &mut UnionDdl::Script(&mut ddl))?;
        Ok(ddl)
    }

    /// [`Self::union`] for a store none of whose tables exist yet: the DDL
    /// is kept in `deferred`, to be run once with [`DeferredDdl::script`].
    pub(crate) fn union_deferred(
        &mut self,
        other: &Schema,
        deferred: &mut DeferredDdl,
    ) -> Result<(), Error> {
        self.union_into(other, &mut UnionDdl::Deferred(deferred))
    }

    fn union_into(&mut self, other: &Schema, ddl: &mut UnionDdl<'_>) -> Result<(), Error> {
        for table in other.tables.values() {
            let name = &table.stored;
            match self.tables.get_mut(name) {
                None => {
                    ddl.create(table);
                    for index in table.null_read_indexes() {
                        ddl.push(&index);
                    }
                    self.tables.insert(name.clone(), table.physical());
                }
                Some(physical) => {
                    let mut large = Vec::new();
                    for column in &table.columns {
                        if let Some(stored) = physical
                            .columns
                            .iter_mut()
                            .find(|stored| stored.stored == column.stored)
                        {
                            // A reopened store knows a column by name only.
                            // It holds nulls if any version may write them,
                            // whichever is admitted last.
                            stored.ty = match column.null_cell() {
                                Some(_) => ValueType::Nullable(Box::new(column.ty.clone())),
                                None => column.ty.clone(),
                            };
                            stored.json = column.json;
                            stored.variants = column.variants.clone();
                            stored.tags = column.tags.clone();
                            stored.join_merge(column, true);
                            continue;
                        }
                        // An enum default is its tag (see [`EnumTags`]).
                        let default = match &column.default {
                            Some(value) => sql_literal(column.cell_sql(value)?)?,
                            None => "NULL".to_owned(),
                        };
                        ddl.add_column(name, format!("{} DEFAULT {default}", column_def(column)));
                        let mut stored = column.clone();
                        stored.name = column.stored.clone();
                        stored.null_reads = None;
                        if crate::large::large_capable(column) {
                            large.push(stored.clone());
                        }
                        physical.columns.push(stored);
                    }
                    if let Some(first) = large.first() {
                        let columns: Vec<&Column> = large.iter().collect();
                        ddl.push(&crate::large::triggers(
                            physical,
                            &columns,
                            Some(&first.stored),
                        ));
                    }
                    for index in &table.indexes {
                        let index = table.stored_index(index);
                        if !physical.indexes.contains(&index) {
                            physical.indexes.push(index.clone());
                            ddl.push(&physical.index_ddl(&index));
                        }
                    }
                    for index in table.null_read_indexes() {
                        ddl.push(&index);
                    }
                }
            }
        }
        Ok(())
    }
}

/// Where [`Schema::union`] puts the DDL it brings a store up with.
enum UnionDdl<'a> {
    /// Into one script, to run now.
    Script(&'a mut String),
    /// Kept to run later, all at once.
    Deferred(&'a mut DeferredDdl),
}

impl UnionDdl<'_> {
    fn create(&mut self, table: &Table) {
        match self {
            Self::Script(script) => script.push_str(&table.ddl()),
            Self::Deferred(deferred) => deferred.created.push(table.clone()),
        }
    }

    /// Add a column (its definition with its default) to stored table
    /// `table` and its history table.
    fn add_column(&mut self, table: &str, definition: String) {
        match self {
            Self::Deferred(deferred) if deferred.created.iter().any(|t| t.stored == table) => {
                deferred
                    .added
                    .entry(table.to_owned())
                    .or_default()
                    .push(definition);
            }
            Self::Script(script) => push_add_column(script, table, &definition),
            Self::Deferred(deferred) => push_add_column(&mut deferred.after, table, &definition),
        }
    }

    fn push(&mut self, sql: &str) {
        match self {
            Self::Script(script) => script.push_str(sql),
            Self::Deferred(deferred) => deferred.after.push_str(sql),
        }
    }
}

fn push_add_column(script: &mut String, table: &str, definition: &str) {
    for target in [table.to_owned(), format!("{table}__h")] {
        script.push_str(&format!(
            "ALTER TABLE {} ADD COLUMN {definition};\n",
            quote(&target)
        ));
    }
}

/// The DDL of a store whose tables do not exist yet, as one schema version
/// after another is unioned into it ([`Schema::union_deferred`]): each
/// table as it was first created, the columns later versions added to it,
/// and the indexes and triggers they added. Its [`Self::script`] creates
/// each table with every column at once, where running each version's DDL
/// in turn creates it and then alters it once per added column. Both leave
/// the same tables, columns, defaults, indexes and triggers, but SQLite
/// re-reads its whole schema after every `ALTER TABLE`: for an app with a
/// long migration history and many tables that dominated opening a fresh
/// store (each version re-read every table of every version before it).
#[derive(Clone, Debug, Default)]
pub(crate) struct DeferredDdl {
    /// Tables in the order they were created, as first created.
    created: Vec<Table>,
    /// Column definitions (with their defaults) added to each created
    /// stored table afterwards, in order.
    added: BTreeMap<String, Vec<String>>,
    /// Everything else, in order, to run after the tables exist.
    after: String,
}

impl DeferredDdl {
    /// Run `sql` once the tables exist.
    pub(crate) fn after(&mut self, sql: &str) {
        self.after.push_str(sql);
    }
}

#[cfg(any(test, feature = "testing"))]
thread_local! {
    /// Tests: the tables each store (by [`crate::storage::Storage::key`])
    /// has deferred, quoted as SQL names them.
    static DEFERRED_TABLES: RefCell<BTreeMap<usize, Vec<String>>> =
        const { RefCell::new(BTreeMap::new()) };
}

/// Tests: note that the store keyed `key` defers `ddl` (or no longer
/// defers any, for `None`), so a statement naming one of its tables fails
/// loudly ([`refuse_deferred_tables`]).
#[cfg(any(test, feature = "testing"))]
pub(crate) fn note_deferred_tables(key: usize, ddl: Option<&DeferredDdl>) {
    let _ = DEFERRED_TABLES.try_with(|tables| {
        let mut tables = tables.borrow_mut();
        match ddl {
            Some(ddl) => {
                let names = ddl
                    .created
                    .iter()
                    .flat_map(|t| [quote(&t.stored), quote(&format!("{}__h", t.stored))])
                    .collect();
                tables.insert(key, names);
            }
            None => {
                tables.remove(&key);
            }
        }
    });
}

/// Tests: panic if `sql`, run on the store keyed `key`, names a table
/// whose DDL that store has deferred. Until [`DeferredDdl::script`] runs,
/// such a statement would fail, or (`PRAGMA table_info`) silently find
/// nothing, where replaying each version's DDL would find the table.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn refuse_deferred_tables(key: usize, sql: &str) {
    // `try_with`: a store dropped at thread exit still runs SQL (see
    // `TAG_UNDO`).
    let _ = DEFERRED_TABLES.try_with(|tables| {
        if let Some(names) = tables.borrow().get(&key)
            && let Some(name) = names.iter().find(|name| sql.contains(name.as_str()))
        {
            panic!("a statement names table {name}, whose DDL is deferred: {sql}");
        }
    });
}

impl DeferredDdl {
    pub(crate) fn script(&self) -> String {
        let mut script = String::new();
        for table in &self.created {
            let added = self.added.get(&table.stored).map_or(&[][..], Vec::as_slice);
            script.push_str(&table.ddl_adding(added));
        }
        script.push_str(&self.after);
        script
    }
}

/// A stored column only versions other than the current one name, in
/// [`Schema::stored_view`]: a write may leave it out whatever its type was
/// there (its stored default fills it).
fn other_versions_column(column: &Column) -> Column {
    let mut column = column.clone();
    column.name = column.stored.clone();
    column.default = None;
    if !column.nullable() {
        column.ty = ValueType::Nullable(Box::new(column.ty));
    }
    column
}

/// Where one schema stores its tables and columns: logical table ->
/// (stored table, logical column -> stored column).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StoredNames {
    pub tables: BTreeMap<String, (String, BTreeMap<String, String>)>,
}

impl Table {
    /// A table known only by its stored column names, as a reopened store
    /// lists it. Enough to extend it and to copy whole rows.
    pub(crate) fn stored_only(name: String, columns: Vec<String>) -> Self {
        Self {
            stored: name.clone(),
            name,
            columns: columns
                .into_iter()
                .filter(|column| !STORED_PROVENANCE.contains(&column.as_str()))
                .map(|name| Column {
                    stored: name.clone(),
                    name,
                    ty: ValueType::Nullable(Box::new(ValueType::U64)),
                    default: None,
                    json: false,
                    json_type: None,
                    variants: None,
                    tags: None,
                    merge: Default::default(),
                    merge_fn: 1,
                    null_reads: None,
                    counting: None,
                })
                .collect(),
            references: BTreeMap::new(),
            policies: TablePolicies::default(),
            indexes: Vec::new(),
            branch_by: Vec::new(),
            branch_key_names: Vec::new(),
            provenance: provenance_columns(),
            stored_provenance: stored_provenance_columns(),
            latest_only: false,
            partition_key: None,
        }
    }

    pub(crate) fn index_name(&self, index: &[String]) -> String {
        format!(
            "{}__ix({})",
            self.stored,
            self.stored_index(index).join(",")
        )
    }

    /// One index. Its name is its stored key list, so re-creating it on a
    /// store that already has it (under any schema version) is a no-op.
    pub(crate) fn index_ddl(&self, index: &[String]) -> String {
        let table = self;
        let lead = if table.branch_by.is_empty() {
            ""
        } else {
            "_branch, "
        };
        let name = table.index_name(index);
        let index = table.stored_index(index);
        let keys: Vec<String> = index
            .iter()
            .map(|c| match elided_as(c) {
                Some(created) => format!("COALESCE({}, {})", quote(c), quote(created)),
                None => quote(c),
            })
            .collect();
        format!(
            "CREATE INDEX IF NOT EXISTS {} ON {}({lead}{}, id);\n",
            quote(&name),
            quote(&table.stored),
            keys.join(", ")
        )
    }

    /// The indexes this version needs beside its own ones ([`Self::index_ddl`])
    /// to search and order by columns it reads through a null default: over
    /// what it reads, `IFNULL(column, default)`. Each is named by what it
    /// holds, so that one another version built serves this one too.
    pub(crate) fn null_read_indexes(&self) -> Vec<String> {
        let mut ddl = Vec::new();
        for index in &self.indexes {
            let mut read = false;
            let (mut names, mut keys) = (Vec::new(), Vec::new());
            for name in index {
                let stored = self.stored_name(name);
                match self.column(name).map(|column| column.null_cell()) {
                    Some(Some(null)) => {
                        let Ok(literal) = sql_literal(Some(null)) else {
                            continue;
                        };
                        read = true;
                        names.push(format!("{stored}={literal}"));
                        keys.push(format!("IFNULL({}, {literal})", quote(stored)));
                    }
                    _ => {
                        names.push(stored.to_owned());
                        keys.push(match elided_as(stored) {
                            Some(created) => {
                                format!("COALESCE({}, {})", quote(stored), quote(created))
                            }
                            None => quote(stored),
                        });
                    }
                }
            }
            if read {
                let lead = if self.branch_by.is_empty() {
                    ""
                } else {
                    "_branch, "
                };
                ddl.push(format!(
                    "CREATE INDEX IF NOT EXISTS {} ON {}({lead}{}, id);\n",
                    quote(&format!(
                        "{}{}({})",
                        self.stored,
                        NULL_READ_INDEX,
                        names.join(",")
                    )),
                    quote(&self.stored),
                    keys.join(", ")
                ));
            }
        }
        ddl
    }

    /// DDL for one table. Columns are declared without a type so SQLite
    /// keeps every value's storage class as bound (no affinity coercion).
    pub(crate) fn ddl(&self) -> String {
        self.ddl_adding(&[])
    }

    /// [`Self::ddl`] with the column definitions `added` (each with its
    /// default, as `ALTER TABLE ... ADD COLUMN` takes it) after its own.
    fn ddl_adding(&self, added: &[String]) -> String {
        let table = self;
        let mut sql = String::new();
        let columns: String = table
            .stored()
            .map(|column| format!(", {}", column_def(column)))
            .chain(added.iter().map(|definition| format!(", {definition}")))
            .collect();
        let name = quote(&table.stored);
        let history = quote(&format!("{}__h", table.stored));
        // `_branch` is the canonical branch key ('' for unbranched tables).
        // Rows are unique per (id, branch); branch views select by `_branch`
        // first, so every index leads with it. A version is at `_clock`: its
        // position, kind and seq (see [`crate::sync::Pos::t`]), under 2^53.
        // A pending version also keeps its writer, `_writer` (node, then tx
        // big-endian; empty for an accepted one), current or in history:
        // two writers' pending versions of a row can share a `_clock`.
        // `_state` is the version's state
        // bits ([`STATE_NO_CONTENT`], [`STATE_DELETED`], and in history
        // [`STATE_AS_SENT`]): 0 for a live version whose commit wrote
        // content. `_base` and `_touched` are what the authority keeps of the
        // version an accepted upload wrote: what it was built on and the
        // columns it authored (SPEC 4 §4.6); NULL everywhere else.
        sql.push_str(&format!(
            "CREATE TABLE {name} (rid INTEGER PRIMARY KEY, id BLOB NOT NULL, \
             _branch BLOB NOT NULL DEFAULT X'', _clock INTEGER NOT NULL, _writer BLOB NOT NULL DEFAULT X'', \
             _state INTEGER NOT NULL DEFAULT 0, _base INTEGER, _touched BLOB{columns}, \
             UNIQUE (id, _branch));\n\
             CREATE INDEX {} ON {name}(_clock);\n\
             CREATE TABLE {history} (id BLOB NOT NULL, _branch BLOB NOT NULL, \
             _clock INTEGER NOT NULL, _writer BLOB NOT NULL DEFAULT X'', _state INTEGER NOT NULL, \
             _base INTEGER, _touched BLOB{columns}, PRIMARY KEY (id, _branch, _clock, _writer)) WITHOUT ROWID;\n",
            quote(&format!("{}__by_clock", table.stored)),
        ));
        for index in &table.indexes {
            sql.push_str(&table.index_ddl(index));
        }
        let large: Vec<&Column> = table
            .stored()
            .filter(|c| crate::large::large_capable(c))
            .collect();
        sql.push_str(&crate::large::triggers(table, &large, None));
        sql
    }
}

/// A stored column's definition: just its stored name. Columns carry no
/// type affinity or collation, so the file opens on any SQLite.
fn column_def(column: &Column) -> String {
    quote(&column.stored)
}

/// A cell as an SQL literal, for DDL defaults.
pub(crate) fn sql_literal(cell: Option<Sql>) -> Result<String, Error> {
    let hex = |v: &[u8]| v.iter().map(|b| format!("{b:02x}")).collect::<String>();
    Ok(match cell {
        None => return Err(unsupported("a NaN default")),
        Some(Sql::Null) => "NULL".to_owned(),
        Some(Sql::Integer(v)) => v.to_string(),
        Some(Sql::Real(v)) => format!("{v:e}"),
        // Text with a NUL has no SQL literal, and a column default must be
        // a literal.
        Some(Sql::Text(v)) => match std::str::from_utf8(&v) {
            Ok(text) if !text.contains('\0') => format!("'{}'", text.replace('\'', "''")),
            _ => return Err(unsupported("a text default with a NUL on an added column")),
        },
        Some(Sql::Blob(v)) => format!("X'{}'", hex(&v)),
    })
}

/// Canonical branch-key bytes for named branch-column values.
pub(crate) fn branch_key(values: &BTreeMap<String, crate::protocol::BranchColumnValue>) -> Vec<u8> {
    let mut key = Vec::new();
    for (name, value) in values {
        key.extend((name.len() as u32).to_be_bytes());
        key.extend(name.as_bytes());
        key.extend((value.0.len() as u32).to_be_bytes());
        key.extend(&value.0);
    }
    key
}

/// The branch columns of a branch key, as [`branch_key`] encoded them.
fn branch_key_values(key: &[u8]) -> BTreeMap<String, crate::protocol::BranchColumnValue> {
    let mut values = BTreeMap::new();
    let mut rest = key;
    let take = |rest: &mut &[u8]| -> Option<Vec<u8>> {
        let len = u32::from_be_bytes(rest.get(..4)?.try_into().ok()?) as usize;
        let bytes = rest.get(4..4 + len)?.to_vec();
        *rest = &rest[4 + len..];
        Some(bytes)
    };
    while !rest.is_empty() {
        let (Some(name), Some(value)) = (take(&mut rest), take(&mut rest)) else {
            break;
        };
        values.insert(
            String::from_utf8_lossy(&name).into_owned(),
            crate::protocol::BranchColumnValue(value),
        );
    }
    values
}

impl Table {
    /// The branch key a row under `key` would move to if `cells` were
    /// written over it: its branch columns, those in `cells` replaced.
    pub(crate) fn branch_key_after(&self, key: &[u8], cells: &BTreeMap<String, Value>) -> Vec<u8> {
        let mut values = branch_key_values(key);
        for column in &self.branch_by {
            if let Some(value) = cells.get(column) {
                let mut value = value.clone();
                while let Value::Nullable(Some(inner)) = value {
                    value = *inner;
                }
                values.insert(
                    self.branch_key_name(column).to_owned(),
                    crate::protocol::BranchColumnValue::from(value),
                );
            }
        }
        self.normalized_branch_key(values)
    }

    /// The branch key a row with these cells lives under.
    pub(crate) fn row_branch_key(&self, cells: &BTreeMap<String, Value>) -> Vec<u8> {
        let mut values = BTreeMap::new();
        for column in &self.branch_by {
            let mut value = cells.get(column).cloned().unwrap_or(Value::Nullable(None));
            while let Value::Nullable(Some(inner)) = value {
                value = *inner;
            }
            values.insert(
                self.branch_key_name(column).to_owned(),
                crate::protocol::BranchColumnValue::from(value),
            );
        }
        self.normalized_branch_key(values)
    }

    /// The name branch column `column` is keyed by in a branch key.
    fn branch_key_name<'a>(&'a self, column: &'a str) -> &'a str {
        match self.branch_by.iter().position(|c| c == column) {
            Some(i) => self.branch_key_names.get(i).map_or(column, String::as_str),
            None => column,
        }
    }

    /// The branch column keyed by `name` in a branch key.
    fn branch_column_keyed<'a>(&'a self, name: &'a str) -> &'a str {
        match self.branch_key_names.iter().position(|n| n == name) {
            Some(i) => &self.branch_by[i],
            None => name,
        }
    }

    /// The branch key of these branch-column values. A branch column at its
    /// default is left out (INV-BVIEW-19): a branch column a later schema
    /// version adds must have an immutable default, so the rows written
    /// before it, and the selectors of versions that do not name it, keep
    /// the key they had and read as that default.
    fn normalized_branch_key(
        &self,
        mut values: BTreeMap<String, crate::protocol::BranchColumnValue>,
    ) -> Vec<u8> {
        values.retain(|name, value| {
            self.branch_default(self.branch_column_keyed(name))
                .is_none_or(|default| *value != crate::protocol::BranchColumnValue::from(default))
        });
        branch_key(&values)
    }

    /// A branch column's declared default, unwrapped from its nullability.
    fn branch_default(&self, column: &str) -> Option<Value> {
        let mut value = self.column(column)?.default.clone()?;
        while let Value::Nullable(Some(inner)) = value {
            value = *inner;
        }
        Some(value)
    }

    /// Branch-column cells named by a selector, decoded by column type.
    pub(crate) fn selector_cells(
        &self,
        selector: &crate::protocol::BranchSelector,
    ) -> Result<BTreeMap<String, Value>, Error> {
        let mut cells = BTreeMap::new();
        for column in &self.branch_by {
            // A selector of a version before the column names its default.
            let Some(encoded) = selector.values.get(column) else {
                let default = self.branch_default(column).ok_or_else(|| {
                    query_error(format!("branch selector has no `{}.{column}`", self.name))
                })?;
                cells.insert(column.clone(), default);
                continue;
            };
            let ty = &self.column(column).expect("branch column").ty;
            let value = encoded
                .decode_as(ty)
                .map_err(|e| query_error(format!("branch selector `{column}`: {e:?}")))?;
            cells.insert(column.clone(), value);
        }
        Ok(cells)
    }

    /// The branch key of a selector for this table ('' when unbranched).
    pub(crate) fn selector_key(
        &self,
        selector: &crate::protocol::BranchSelector,
    ) -> Result<Vec<u8>, Error> {
        if self.branch_by.is_empty() {
            return Ok(Vec::new());
        }
        Ok(self.row_branch_key(&self.selector_cells(selector)?))
    }
}

pub(crate) fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A current row, mirroring the parts of `crate::node::CurrentRow` the
/// integration tests read: identity, deletion, and projected cells.
#[derive(Clone, Debug, PartialEq)]
pub struct CurrentRow {
    pub(crate) table: Arc<str>,
    pub(crate) id: RowUuid,
    /// Where the row's version is.
    pub(crate) seq: crate::db::Pos,
    /// The version's writer as history keys it (`_writer`), when the read
    /// carried it: empty for an accepted version.
    pub(crate) writer: Option<Arc<[u8]>>,
    pub(crate) deleted: bool,
    /// Projected cells in projection order. `None` is an unwritten cell.
    pub(crate) cells: Arc<Vec<(String, Option<Value>)>>,
    /// The declared type of each projected cell, shared by a read's rows.
    pub(crate) types: Arc<[ValueType]>,
    /// A flat join's joined source rows in declared order, after the root
    /// (`id`): with it, the row's occurrence. Empty for other reads.
    pub(crate) joined: Arc<[JoinedRow]>,
    /// A flat join's root version when the root is a history source.
    pub(crate) version: Option<SourceVersion>,
    /// A union read's arm label: with the row, its occurrence.
    pub(crate) union_arm: Option<Arc<str>>,
}

/// A history version's transaction identity, `(tx, node)` as its
/// `$transactionId` reads.
pub type SourceVersion = (u64, crate::ids::NodeUuid);

/// A row's result key: the row itself, or a flat join's root followed by
/// its joined source rows, each with its history version if it has one,
/// and for a union read the arm that matched it (at the root's position).
/// Relations arrive as nested rows, not joined outputs.
pub fn occurrence_key(
    root: RowUuid,
    version: Option<SourceVersion>,
    joined: &[JoinedRow],
    union_arm: Option<&str>,
) -> jazz_types::object::ResultKey {
    use jazz_types::object::{ObjectId, OutputOccurrenceId, ResultKey, SourceOccurrenceId};
    let source = |row: RowUuid, version: Option<SourceVersion>| {
        let id = ObjectId::from_uuid(row.0);
        match version {
            Some((tx, node)) => SourceOccurrenceId::history(id, jazz_types::time::TxTime(tx), node),
            None => SourceOccurrenceId::current(id),
        }
    };
    if joined.is_empty() && version.is_none() && union_arm.is_none() {
        return ResultKey::from_occurrence(OutputOccurrenceId::single_source(ObjectId::from_uuid(
            root.0,
        )));
    }
    ResultKey::from_occurrence(
        OutputOccurrenceId::from_source_occurrences(
            source(root, version),
            joined
                .iter()
                .map(|joined| source(joined.row, joined.version)),
            union_arm.map(|label| (0, label.to_owned())),
        )
        .expect("a union arm label is 1..=4096 bytes, as union_plan checks"),
    )
}

/// One joined source row of a flat-join occurrence: the row, and its
/// version when the source is a history relation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JoinedRow {
    pub row: RowUuid,
    pub version: Option<SourceVersion>,
}

impl CurrentRow {
    pub fn row_uuid(&self) -> RowUuid {
        self.id
    }

    pub fn table(&self) -> &str {
        &self.table
    }

    /// A flat join's joined source rows in declared order (the root is
    /// [`Self::row_uuid`]); empty for other reads.
    pub fn joined_rows(&self) -> &[JoinedRow] {
        &self.joined
    }

    /// A flat join's root version, when its root is a history source.
    pub(crate) fn root_version(&self) -> Option<SourceVersion> {
        self.version
    }

    /// A union read's arm label (the arm that matched this occurrence of
    /// the row); `None` for other reads.
    pub fn union_arm(&self) -> Option<&str> {
        self.union_arm.as_deref()
    }

    /// The row's result key ([`occurrence_key`]).
    pub fn occurrence_key(&self) -> jazz_types::object::ResultKey {
        occurrence_key(self.id, self.version, &self.joined, self.union_arm())
    }

    pub fn is_deleted(&self) -> bool {
        self.deleted
    }

    /// Where this row version is: its banded position `_clock`.
    pub fn seq(&self) -> crate::db::Pos {
        self.seq
    }

    /// A projected cell by column name.
    pub fn cell(&self, column: &str) -> Option<Value> {
        self.cells
            .iter()
            .find(|(name, _)| name == column)
            .and_then(|(_, value)| value.clone())
    }

    /// A projected cell by projection position.
    pub fn cell_at(&self, index: usize) -> Option<Value> {
        self.cells.get(index).and_then(|(_, value)| value.clone())
    }

    /// The declared type of each projected cell, in projection order.
    pub fn cell_types(&self) -> &[ValueType] {
        &self.types
    }

    /// Projected cells in projection order.
    pub fn cells(&self) -> impl Iterator<Item = (&str, Option<&Value>)> {
        self.cells
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_ref()))
    }
}

impl ResultNode {
    /// The node's row with each relation appended as a cell under its
    /// column name: an array of records, each the child's `row_uuid`
    /// followed by its own cells (relations nested the same way). This is
    /// the shape the bindings publish for relation reads.
    pub(crate) fn into_nested_row(self) -> Result<CurrentRow, Error> {
        let ResultNode { row, relations } = self;
        if relations.is_empty() {
            return Ok(row);
        }
        let mut cells = (*row.cells).clone();
        let mut types = row.types.to_vec();
        for (name, relation) in relations {
            let children = match relation {
                ResultRelation::Array(children) => children,
                ResultRelation::Null | ResultRelation::Hole => Vec::new(),
            };
            let children = children
                .into_iter()
                .map(ResultNode::into_nested_row)
                .collect::<Result<Vec<_>, _>>()?;
            let (element, values) = child_records(&children)?;
            cells.push((name, Some(Value::Array(values))));
            types.push(ValueType::Array(Box::new(element)));
        }
        Ok(CurrentRow {
            cells: Arc::new(cells),
            types: types.into(),
            ..row
        })
    }
}

/// One relation's children as records under a shared descriptor. A field
/// is nullable when its declared type is, or when any child left it
/// unwritten. A nested relation's type is its siblings' widest: an empty
/// relation names no fields, and a child's own unwritten cells widen only
/// its records, so each child's value is re-encoded under the shared type.
fn child_records(children: &[CurrentRow]) -> Result<(ValueType, Vec<Value>), Error> {
    let mut fields = vec![("row_uuid".to_owned(), ValueType::Uuid)];
    if let Some(first) = children.first() {
        for (index, ((name, _), ty)) in first.cells().zip(first.cell_types()).enumerate() {
            let unwritten = children
                .iter()
                .any(|child| child.cells.get(index).is_some_and(|(_, v)| v.is_none()));
            // A nested relation's records: the type its non-empty values share.
            let mut shared: Option<ValueType> = None;
            for child in children
                .iter()
                .filter(|child| !relation_is_empty(child, index))
            {
                if let (Some((_, Some(Value::Array(_)))), Some(own)) =
                    (child.cells.get(index), child.types.get(index))
                {
                    shared = Some(match shared {
                        None => own.clone(),
                        Some(ty) => widen(&ty, own)?,
                    });
                }
            }
            let ty = shared.unwrap_or_else(|| ty.clone());
            let ty = match ty {
                ValueType::Nullable(_) => ty,
                _ if unwritten => ValueType::Nullable(Box::new(ty)),
                _ => ty,
            };
            fields.push((name.to_owned(), ty));
        }
    }
    let descriptor = RecordDescriptor::new(fields.clone());
    let mut values = Vec::with_capacity(children.len());
    for child in children {
        if child.cells.len() + 1 != fields.len() {
            return Err(Error::new(
                ErrorCode::Query,
                "relation children with different projections",
            ));
        }
        let mut record = vec![Value::Uuid(child.id.0)];
        for ((_, value), (_, ty)) in child.cells.iter().zip(&fields[1..]) {
            record.push(match value {
                None => Value::Nullable(None),
                Some(value) => coerce(value, ty)?,
            });
        }
        let raw = descriptor
            .create(&record)
            .map_err(|error| Error::new(ErrorCode::Query, format!("relation record: {error}")))?;
        values.push(Value::Record(OwnedRecord::new(raw, descriptor)));
    }
    Ok((ValueType::Record(Box::new(descriptor)), values))
}

/// Whether a child's cell at `index` is an empty nested relation.
fn relation_is_empty(child: &CurrentRow, index: usize) -> bool {
    matches!(child.cells.get(index), Some((_, Some(Value::Array(items)))) if items.is_empty())
}

/// The narrowest type both relation types' values fit: nullable if either
/// is, record fields widened pairwise.
pub(crate) fn widen(a: &ValueType, b: &ValueType) -> Result<ValueType, Error> {
    if a == b {
        return Ok(a.clone());
    }
    Ok(match (a, b) {
        (ValueType::Nullable(x), ValueType::Nullable(y)) => {
            ValueType::Nullable(Box::new(widen(x, y)?))
        }
        (ValueType::Nullable(x), y) | (y, ValueType::Nullable(x)) => {
            ValueType::Nullable(Box::new(widen(x, y)?))
        }
        (ValueType::Array(x), ValueType::Array(y)) => ValueType::Array(Box::new(widen(x, y)?)),
        (ValueType::Record(x), ValueType::Record(y))
            if x.fields().len() == y.fields().len()
                && x.fields()
                    .iter()
                    .zip(y.fields())
                    .all(|(f, g)| f.name == g.name) =>
        {
            let fields = x
                .fields()
                .iter()
                .zip(y.fields())
                .map(|(f, g)| {
                    Ok((
                        f.name.clone().unwrap_or_default(),
                        widen(&f.value_type, &g.value_type)?,
                    ))
                })
                .collect::<Result<Vec<_>, Error>>()?;
            ValueType::Record(Box::new(RecordDescriptor::new(fields)))
        }
        // An empty relation's records name only their row id.
        (ValueType::Record(x), other @ ValueType::Record(_))
        | (other @ ValueType::Record(_), ValueType::Record(x))
            if x.fields().len() == 1 =>
        {
            other.clone()
        }
        _ => {
            return Err(Error::new(
                ErrorCode::Query,
                "relation children with different projections",
            ));
        }
    })
}

/// `value` re-encoded as `ty`, a type [`widen`] produced from its own.
pub(crate) fn coerce(value: &Value, ty: &ValueType) -> Result<Value, Error> {
    Ok(match (value, ty) {
        (Value::Nullable(None), _) => Value::Nullable(None),
        (Value::Nullable(Some(inner)), ValueType::Nullable(t)) => {
            Value::Nullable(Some(Box::new(coerce(inner, t)?)))
        }
        (value, ValueType::Nullable(t)) => Value::Nullable(Some(Box::new(coerce(value, t)?))),
        (Value::Array(items), ValueType::Array(t)) => Value::Array(
            items
                .iter()
                .map(|item| coerce(item, t))
                .collect::<Result<_, _>>()?,
        ),
        (Value::Record(record), ValueType::Record(descriptor))
            if record.descriptor() != descriptor.as_ref() =>
        {
            let values = record.to_values().map_err(|error| {
                Error::new(ErrorCode::Query, format!("relation record: {error}"))
            })?;
            let values = values
                .iter()
                .zip(descriptor.fields())
                .map(|(value, field)| coerce(value, &field.value_type))
                .collect::<Result<Vec<_>, _>>()?;
            let raw = descriptor.create(&values).map_err(|error| {
                Error::new(ErrorCode::Query, format!("relation record: {error}"))
            })?;
            Value::Record(OwnedRecord::new(raw, **descriptor))
        }
        (value, _) => value.clone(),
    })
}

/// The variants of an enum column, or of an array of enum values.
fn enum_variants(ty: &crate::tools::ColumnType) -> Option<Vec<String>> {
    match ty {
        crate::tools::ColumnType::Enum { variants } => Some(variants.clone()),
        crate::tools::ColumnType::Array { element } => enum_variants(element),
        _ => None,
    }
}

fn holds_json(ty: &crate::tools::ColumnType) -> bool {
    match ty {
        crate::tools::ColumnType::Json { .. } => true,
        crate::tools::ColumnType::Array { element } => holds_json(element),
        _ => false,
    }
}

/// How the values written to a column that holds JSON are checked: against
/// the column's declared public type, whose JSON Schema is compiled once, on
/// first use. Every value a write authors is checked here, local or uploaded
/// by a peer, so the schema holds for every value the store accepts, not
/// only for writers whose own validator agrees.
#[derive(Debug)]
pub struct JsonCheck {
    ty: crate::tools::ColumnType,
    compiled: std::cell::OnceCell<crate::tools::CompiledSchema>,
}

impl JsonCheck {
    fn new(ty: crate::tools::ColumnType) -> Self {
        Self {
            ty,
            compiled: std::cell::OnceCell::new(),
        }
    }

    /// Check a written cell: its JSON text must parse and match the schema.
    pub(crate) fn check(&self, value: &Value, path: &str) -> Result<(), String> {
        self.check_as(&self.ty, value, path)
    }

    fn check_as(
        &self,
        ty: &crate::tools::ColumnType,
        value: &Value,
        path: &str,
    ) -> Result<(), String> {
        use crate::tools::ColumnType;
        match (ty, value) {
            (_, Value::Nullable(None)) => Ok(()),
            (_, Value::Nullable(Some(inner))) => self.check_as(ty, inner, path),
            (ColumnType::Json { .. }, Value::String(text)) => self.check_text(text, path),
            (ColumnType::Array { element }, Value::Array(items)) => {
                items.iter().enumerate().try_for_each(|(index, item)| {
                    self.check_as(element, item, &format!("{path}[{index}]"))
                })
            }
            _ => Ok(()),
        }
    }

    /// Check one JSON document, given as its text.
    pub(crate) fn check_text(&self, text: &str, path: &str) -> Result<(), String> {
        let instance: serde_json::Value = serde_json::from_str(text)
            .map_err(|error| format!("invalid JSON for column `{path}`: {error}"))?;
        match self.compiled(path)? {
            Some(schema) => schema
                .validate(&instance)
                .map_err(|error| crate::tools::json_schema_failure(error, path)),
            None => Ok(()),
        }
    }

    /// The declared schema, compiled; `None` if the column declares none. A
    /// schema that fails to compile is tried again on the next check (a
    /// browser host may install its validator later).
    fn compiled(&self, path: &str) -> Result<Option<&crate::tools::CompiledSchema>, String> {
        let mut ty = &self.ty;
        while let crate::tools::ColumnType::Array { element } = ty {
            ty = element;
        }
        let crate::tools::ColumnType::Json {
            schema: Some(schema),
        } = ty
        else {
            return Ok(None);
        };
        if let Some(compiled) = self.compiled.get() {
            return Ok(Some(compiled));
        }
        let compiled = crate::tools::CompiledSchema::new(schema)
            .map_err(|error| crate::tools::json_schema_failure(error, path))?;
        Ok(Some(self.compiled.get_or_init(|| compiled)))
    }
}

#[cfg(test)]
mod key_tests {
    use super::Sql;

    /// The keys this form replaced: `Debug` prints.
    fn old(value: &Sql) -> String {
        format!("{value:?}")
    }

    fn edge_values() -> Vec<Sql> {
        let mut out = vec![Sql::Null];
        for v in [0, 1, -1, 10, i64::MIN, i64::MAX] {
            out.push(Sql::Integer(v));
        }
        for v in [
            0.0,
            -0.0,
            1.0,
            -1.0,
            0.1,
            1e300,
            f64::MIN_POSITIVE,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            -f64::NAN,
            f64::from_bits(0x7ff8_0000_0000_0001),
        ] {
            out.push(Sql::Real(v));
        }
        for bytes in [&b""[..], b"1", b"a", b"ab", b"\x00", b"\xff\x00", b"I1"] {
            out.push(Sql::Text(bytes.to_vec()));
            out.push(Sql::Blob(bytes.to_vec()));
        }
        out
    }

    /// Same key exactly when the old key was the same, both ways: a pair
    /// that matched and no longer does would be a missed wake.
    #[test]
    fn keys_keep_the_equality_classes_of_debug_prints() {
        let mut values = edge_values();
        let mut state: u64 = 0x2545_f491_4f6c_dd1d;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..4000 {
            let r = next();
            values.push(match r % 5 {
                0 => Sql::Null,
                1 => Sql::Integer((next() % 7) as i64 - 3),
                2 => Sql::Real(f64::from_bits(next())),
                3 => Sql::Text((0..r % 4).map(|_| (next() % 3) as u8).collect()),
                _ => Sql::Blob((0..r % 4).map(|_| (next() % 3) as u8).collect()),
            });
        }
        for a in &values[..200] {
            for b in &values {
                assert_eq!(
                    old(a) == old(b),
                    a.key() == b.key(),
                    "{a:?} vs {b:?}: keys {} / {}",
                    a.key(),
                    b.key()
                );
            }
        }
    }
}
