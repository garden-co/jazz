//! A store's schema objects, as `sqlite_master` lists them, read once and
//! kept while the schema cannot have changed.
//!
//! SQLite keeps no index on `sqlite_master`, so every statement reading it
//! visits every table, index and trigger the store holds. A Durable Object
//! bills each of those rows. Opening a store asks about a dozen questions
//! of it (does this table exist, which triggers watch that one); each is
//! answered here from one read.
//!
//! A copy is kept only where the connection can tell when it goes stale
//! ([`SchemaStamp`]): on a native file, by SQLite's `schema_version`, which
//! a change on any connection moves; on a Durable Object's or an actor's
//! own SQL, whose every handle is in this process, by the changes noted
//! below. A store drops its copy before SQL that may change its schema
//! (`CREATE`, `ALTER`, `DROP`; a `CREATE ... IF NOT EXISTS` of an object
//! it already lists changes nothing), and after a rollback
//! ([`crate::values::rollbacks`]).

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::options::Error;
use crate::storage::{SchemaStamp, SqlConnection, Storage};
use crate::values::storage;

/// One row of `sqlite_master`.
#[derive(Debug, Clone)]
pub(crate) struct SchemaObject {
    pub kind: String,
    pub name: String,
    pub table: String,
    pub sql: Option<String>,
}

/// Every schema object a store held when read, in `sqlite_master` order.
#[derive(Debug, Default)]
pub(crate) struct Master {
    objects: Vec<SchemaObject>,
}

impl Master {
    /// Every object, in `sqlite_master` order.
    pub fn objects(&self) -> &[SchemaObject] {
        &self.objects
    }

    /// The first object named exactly `name` (`WHERE name = ?`).
    pub fn named(&self, name: &str) -> Option<&SchemaObject> {
        self.objects.iter().find(|object| object.name == name)
    }

    /// The first object named `name` as `COLLATE NOCASE` compares (ASCII
    /// case folded).
    pub fn named_nocase(&self, name: &str) -> Option<&SchemaObject> {
        self.objects
            .iter()
            .find(|object| object.name.eq_ignore_ascii_case(name))
    }

    /// Whether a table is named exactly `name`.
    pub fn has_table(&self, name: &str) -> bool {
        self.objects
            .iter()
            .any(|object| object.kind == "table" && object.name == name)
    }

    /// Every trigger, in `sqlite_master` order.
    pub fn triggers(&self) -> impl Iterator<Item = &SchemaObject> {
        self.objects
            .iter()
            .filter(|object| object.kind == "trigger")
    }
}

/// When a kept copy was read, to tell whether it still holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReadAt {
    rollbacks: u64,
    stamp: SchemaStamp,
    /// [`SCHEMA_CHANGES`] then, for a [`SchemaStamp::Process`] store.
    changes: u64,
}

thread_local! {
    /// By store ([`Storage::key`]): its schema objects, and when they were
    /// read.
    static MASTERS: RefCell<HashMap<usize, (ReadAt, Master)>> = RefCell::default();
}

/// Schema changes any store in this process noted ([`note_sql`]). A
/// [`SchemaStamp::Process`] store shares its database with the other
/// handles on it (a Durable Object's reader, a host's own registry), so
/// a change through any of them makes every such copy stale; a store of
/// another database only reads its copy again.
static SCHEMA_CHANGES: AtomicU64 = AtomicU64::new(0);

/// Answer `f` from `conn`'s schema objects, reading `sqlite_master` only
/// when no current copy is kept.
pub(crate) async fn with_master<Driver: SqlConnection, T>(
    conn: &Storage<Driver>,
    f: impl FnOnce(&Master) -> T,
) -> Result<T, Error> {
    let key = conn.key();
    let at = ReadAt {
        rollbacks: crate::values::rollbacks(conn),
        stamp: conn.schema_stamp(),
        changes: SCHEMA_CHANGES.load(Ordering::Acquire),
    };
    let keeps = match at.stamp {
        SchemaStamp::Version(_) | SchemaStamp::Process => true,
        SchemaStamp::Unknown => false,
    };
    let current = |kept: &ReadAt| match at.stamp {
        // The file's own counter covers every connection: changes noted
        // by unrelated stores don't matter.
        SchemaStamp::Version(_) => kept.rollbacks == at.rollbacks && kept.stamp == at.stamp,
        SchemaStamp::Process => *kept == at,
        SchemaStamp::Unknown => false,
    };
    let fresh = keeps
        && MASTERS
            .try_with(|masters| {
                masters
                    .borrow()
                    .get(&key)
                    .is_some_and(|(kept, _)| current(kept))
            })
            .unwrap_or(false);
    if fresh {
        return MASTERS
            .try_with(|masters| f(&masters.borrow()[&key].1))
            .map_err(|_| closing());
    }
    let objects: Vec<SchemaObject> = (async {
        let mut statement =
            conn.prepare("SELECT type, name, tbl_name, sql FROM sqlite_master", false)?;
        {
            statement
                .query_map([], |row| {
                    Ok(SchemaObject {
                        kind: row.get(0)?,
                        name: row.get(1)?,
                        table: row.get(2)?,
                        sql: row.get(3)?,
                    })
                })
                .await?
                .collect::<_>()
                .await
        }
    })
    .await
    .map_err(storage)?;
    let master = Master { objects };
    if !keeps {
        return Ok(f(&master));
    }
    let mut master = Some(master);
    let _ = MASTERS.try_with(|masters| {
        masters
            .borrow_mut()
            .insert(key, (at, master.take().expect("read once")));
    });
    match master {
        // The thread is exiting: answer from this read, keep nothing.
        Some(master) => Ok(f(&master)),
        None => MASTERS
            .try_with(|masters| f(&masters.borrow()[&key].1))
            .map_err(|_| closing()),
    }
}

fn closing() -> Error {
    Error::new(crate::options::ErrorCode::Storage, "store is closing")
}

/// `sql` is about to run on the store keyed `key`: if it may change the
/// schema, drop that store's copy and count a change ([`SCHEMA_CHANGES`]).
pub(crate) fn note_sql(key: usize, sql: &str) {
    if !mentions_ddl(sql) {
        return;
    }
    let changes = MASTERS
        .try_with(|masters| {
            let mut masters = masters.borrow_mut();
            let changes = masters
                .get(&key)
                .is_none_or(|(_, master)| changes_schema(sql, master));
            if changes {
                masters.remove(&key);
            }
            changes
        })
        .unwrap_or(true);
    if changes {
        SCHEMA_CHANGES.fetch_add(1, Ordering::AcqRel);
    }
}

/// A store rolled back. A [`SchemaStamp::Process`] handle sharing its
/// database (a Durable Object's chunk reader) sees the store's open scope,
/// so it may have kept a copy with a change the rollback undid: count a
/// change ([`SCHEMA_CHANGES`]) so every such copy is read again.
pub(crate) fn note_rollback() {
    SCHEMA_CHANGES.fetch_add(1, Ordering::AcqRel);
}

/// Drop the store's copy as it closes.
pub(crate) fn forget(key: usize) {
    let _ = MASTERS.try_with(|masters| masters.borrow_mut().remove(&key));
}

/// The words of `sql` outside string literals and comments, with quoted
/// identifiers kept as one word, unquoted.
fn words(sql: &str) -> Vec<String> {
    let bytes = sql.as_bytes();
    let mut words = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        match c {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            i += 1;
                        } else {
                            break;
                        }
                    }
                    i += 1;
                }
                i += 1;
            }
            b'"' | b'`' | b'[' => {
                let close = if c == b'[' { b']' } else { c };
                let mut word = Vec::new();
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == close {
                        if close != b']' && bytes.get(i + 1) == Some(&close) {
                            word.push(close);
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    word.push(bytes[i]);
                    i += 1;
                }
                i += 1;
                words.push(String::from_utf8_lossy(&word).into_owned());
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i += 2;
            }
            c if c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80 => {
                let start = i;
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] >= 0x80)
                {
                    i += 1;
                }
                words.push(sql[start..i].to_owned());
            }
            b'.' | b';' | b'(' => {
                words.push((c as char).to_string());
                i += 1;
            }
            _ => i += 1,
        }
    }
    words
}

/// A cheap first look: whether `sql` holds a DDL keyword anywhere. Most
/// statements do not, and skip [`changes_schema`].
fn mentions_ddl(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    ["create", "alter", "drop", "vacuum"].iter().any(|word| {
        bytes.windows(word.len()).enumerate().any(|(at, window)| {
            window.eq_ignore_ascii_case(word.as_bytes())
                && (at == 0 || !is_word_byte(bytes[at - 1]))
                && bytes
                    .get(at + word.len())
                    .is_none_or(|next| !is_word_byte(*next))
        })
    })
}

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80
}

/// Whether `sql` may change the schema `master` lists. Any `ALTER`,
/// `DROP` or `VACUUM` may; a `CREATE` may unless it is
/// `CREATE [UNIQUE|TEMP] kind IF NOT EXISTS name` for an object `master`
/// already lists, which SQLite skips.
fn changes_schema(sql: &str, master: &Master) -> bool {
    let words = words(sql);
    let is = |at: usize, word: &str| words.get(at).is_some_and(|w| w.eq_ignore_ascii_case(word));
    for (at, word) in words.iter().enumerate() {
        if ["alter", "drop", "vacuum"]
            .iter()
            .any(|ddl| word.eq_ignore_ascii_case(ddl))
        {
            return true;
        }
        if !word.eq_ignore_ascii_case("create") {
            continue;
        }
        let mut next = at + 1;
        while ["unique", "temp", "temporary", "virtual"]
            .iter()
            .any(|w| is(next, w))
        {
            next += 1;
        }
        if !["table", "index", "trigger", "view"]
            .iter()
            .any(|w| is(next, w))
        {
            return true;
        }
        if !(is(next + 1, "if") && is(next + 2, "not") && is(next + 3, "exists")) {
            return true;
        }
        let Some(name) = words.get(next + 4) else {
            return true;
        };
        if is(next + 5, ".") || master.named_nocase(name).is_none() {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn master(names: &[&str]) -> Master {
        Master {
            objects: names
                .iter()
                .map(|name| SchemaObject {
                    kind: "table".to_owned(),
                    name: (*name).to_owned(),
                    table: (*name).to_owned(),
                    sql: None,
                })
                .collect(),
        }
    }

    fn changes(sql: &str, names: &[&str]) -> bool {
        mentions_ddl(sql) && changes_schema(sql, &master(names))
    }

    /// A copy one connection keeps sees a table another connection to the
    /// file creates after it was read (a host's reader beside the store's
    /// writer): SQLite's `schema_version` moves for both.
    #[test]
    fn a_copy_sees_a_table_another_connection_creates() {
        let dir = std::env::temp_dir().join(format!("jazz-master-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.sqlite");
        let writer = Storage::open(&path).unwrap();
        let reader = Storage::open(&path).unwrap();
        let has = |conn: &Storage| {
            crate::options::block_on(with_master(conn, |master| master.has_table("t"))).unwrap()
        };
        assert!(!has(&reader));
        crate::options::block_on(writer.execute_batch("CREATE TABLE t (a)")).unwrap();
        assert!(has(&reader), "the reader's copy went stale");
        assert!(has(&writer));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A storage-level test is needed: only a second handle on one host
    /// database (a Durable Object's chunk reader beside its store) shares
    /// the writer's open scope, and the copy lives below every public API.
    /// The reader looks before the writer creates a table, and must see it
    /// after.
    #[cfg(feature = "sqlite")]
    #[test]
    fn a_shared_reader_sees_a_table_its_writer_creates() {
        let writer = Storage::managed_emulation_in_memory().unwrap();
        let reader = writer.shared_reader().expect("a host shares its SQL");
        let has = |conn: &Storage<_>| {
            crate::options::block_on(with_master(conn, |master| master.has_table("t"))).unwrap()
        };
        assert!(!has(&reader));
        crate::options::block_on(writer.execute_batch("CREATE TABLE t (a)")).unwrap();
        assert!(has(&reader), "the reader's copy went stale");
    }

    /// A storage-level test is needed, as above. The writer creates a table
    /// in a scope, the shared reader sees it there, and the scope rolls
    /// back:
    ///
    /// ```text
    /// writer ──scope{ CREATE t ──► reader: t ✓ ──► rollback }──► reader: t ✗
    /// ```
    #[cfg(feature = "sqlite")]
    #[test]
    fn a_shared_reader_drops_a_table_its_writer_rolled_back() {
        let writer = Storage::managed_emulation_in_memory().unwrap();
        let reader = writer.shared_reader().expect("a host shares its SQL");
        let has = |conn: &Storage<_>| {
            crate::options::block_on(with_master(conn, |master| master.has_table("t"))).unwrap()
        };
        assert!(!has(&reader));
        let rolled_back = crate::options::block_on(writer.scope("deploy", async |tx| {
            tx.execute_batch("CREATE TABLE t (a)")
                .await
                .map_err(storage)?;
            assert!(has(&reader), "the reader sees the open scope");
            Err::<(), _>(Error::new(crate::options::ErrorCode::Storage, "undo"))
        }));
        assert!(rolled_back.is_err());
        assert!(!has(&writer));
        assert!(!has(&reader), "the reader kept a rolled-back table");
    }

    #[test]
    fn statements_without_ddl_keep_the_copy() {
        assert!(!changes("SELECT created_at, dropped FROM t", &[]));
        assert!(!changes(
            "INSERT INTO t (a) VALUES ('CREATE TABLE x (a)')",
            &[]
        ));
        assert!(!changes("UPDATE t SET a = 1 -- drop table t", &[]));
    }

    #[test]
    fn ddl_drops_the_copy_unless_it_creates_nothing_new() {
        assert!(changes("CREATE TABLE t (a)", &["t"]));
        assert!(changes("CREATE TABLE IF NOT EXISTS u (a)", &["t"]));
        assert!(!changes("CREATE TABLE IF NOT EXISTS T (a)", &["t"]));
        assert!(!changes(
            "create unique index if not exists \"t\" on x (a)",
            &["t"]
        ));
        assert!(changes("CREATE TABLE IF NOT EXISTS main.t (a)", &["t"]));
        assert!(changes("ALTER TABLE t ADD COLUMN b", &["t"]));
        assert!(changes("DROP INDEX IF EXISTS t", &["t"]));
        assert!(!changes(
            "CREATE TABLE IF NOT EXISTS t (a); CREATE INDEX IF NOT EXISTS [i] ON t (a);",
            &["t", "i"]
        ));
        assert!(changes(
            "CREATE TABLE IF NOT EXISTS t (a); CREATE INDEX IF NOT EXISTS j ON t (a);",
            &["t", "i"]
        ));
    }
}
