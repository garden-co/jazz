//! A store's schema objects, as `sqlite_master` lists them, read once and
//! kept while the schema cannot have changed.
//!
//! SQLite keeps no index on `sqlite_master`, so every statement reading it
//! visits every table, index and trigger the store holds. A Durable Object
//! bills each of those rows. Opening a store asks about a dozen questions
//! of it (does this table exist, which triggers watch that one); each is
//! answered here from one read.
//!
//! The copy is dropped when this store runs SQL that may change its schema
//! (`CREATE`, `ALTER`, `DROP`; a `CREATE ... IF NOT EXISTS` of an object it
//! already lists changes nothing), and when a rollback may have undone
//! such a change ([`crate::values::rollbacks`]). Jazz is the only writer
//! of a store's schema while it is open.

use std::cell::RefCell;
use std::collections::HashMap;

use crate::options::Error;
use crate::storage::{SqlConnection, Storage};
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

thread_local! {
    /// By store ([`Storage::key`]): its schema objects, and its rollback
    /// count when they were read.
    static MASTERS: RefCell<HashMap<usize, (u64, Master)>> = RefCell::default();
}

/// Answer `f` from `conn`'s schema objects, reading `sqlite_master` only
/// when no current copy is kept.
pub(crate) async fn with_master<Driver: SqlConnection, T>(
    conn: &Storage<Driver>,
    f: impl FnOnce(&Master) -> T,
) -> Result<T, Error> {
    let key = conn.key();
    let at = crate::values::rollbacks(conn);
    let current = MASTERS
        .try_with(|masters| {
            masters
                .borrow()
                .get(&key)
                .is_some_and(|(since, _)| *since == at)
        })
        .unwrap_or(false);
    if !current {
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
        let mut master = Some(Master { objects });
        let _ = MASTERS.try_with(|masters| {
            masters
                .borrow_mut()
                .insert(key, (at, master.take().expect("read once")));
        });
        if let Some(master) = master {
            // The thread is exiting: answer from this read, keep nothing.
            return Ok(f(&master));
        }
    }
    MASTERS
        .try_with(|masters| f(&masters.borrow()[&key].1))
        .map_err(|_| Error::new(crate::options::ErrorCode::Storage, "store is closing"))
}

/// `sql` is about to run on the store keyed `key`: drop its copy if `sql`
/// may change the schema.
pub(crate) fn note_sql(key: usize, sql: &str) {
    if !mentions_ddl(sql) {
        return;
    }
    let _ = MASTERS.try_with(|masters| {
        let mut masters = masters.borrow_mut();
        if masters
            .get(&key)
            .is_some_and(|(_, master)| changes_schema(sql, master))
        {
            masters.remove(&key);
        }
    });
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
