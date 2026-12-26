//! Keeps a core's rows and full history in SQLite.
use crate::{core::*, sqlite::*, types::*, wire::*};
use std::ffi::CStr;

/// Prepared statements for one database, and what to follow for the rows that changed.
pub struct Saver<'db> {
    db: &'db Db,
    issues: Stmt<'db>,
    comments: Stmt<'db>,
    history: Stmt<'db>,
    subs: [usize; 2],
}

const TABLES: &CStr = c"
    CREATE TABLE issues(id BLOB PRIMARY KEY, seq INTEGER, deleted INTEGER, title TEXT, done INTEGER, project INTEGER, owner INTEGER, votes INTEGER, tags BLOB) WITHOUT ROWID;
    CREATE INDEX by_project ON issues(project, title);
    CREATE TABLE comments(id BLOB PRIMARY KEY, seq INTEGER, deleted INTEGER, body TEXT, issue INTEGER, owner INTEGER) WITHOUT ROWID;
    CREATE TABLE history(tbl INTEGER, id BLOB, seq INTEGER, tx_time INTEGER, node INTEGER, cells BLOB, PRIMARY KEY(tbl, id, seq)) WITHOUT ROWID;";

impl<'db> Saver<'db> {
    /// Create the tables in a new database and start following `core`, which holds no rows yet.
    pub fn open(db: &'db Db, core: &mut Core) -> Result<Saver<'db>> {
        db.exec(TABLES)?;
        Ok(Saver {
            db,
            issues: db
                .prepare(c"INSERT OR REPLACE INTO issues VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)")?,
            comments: db.prepare(c"INSERT OR REPLACE INTO comments VALUES(?1,?2,?3,?4,?5,?6)")?,
            history: db.prepare(c"INSERT INTO history VALUES(?1,?2,?3,?4,?5,?6)")?,
            subs: [core.follow(0), core.follow(1)],
        })
    }

    /// Save every row that changed after position `since`, with each new version, in one transaction.
    pub fn save(&mut self, core: &mut Core, since: u64) -> Result<()> {
        self.db.exec(c"BEGIN")?;
        let saved = save_table(
            core,
            0,
            self.subs[0],
            since,
            &mut self.issues,
            &mut self.history,
        )
        .and_then(|()| {
            save_table(
                core,
                1,
                self.subs[1],
                since,
                &mut self.comments,
                &mut self.history,
            )
        })
        .and_then(|()| self.db.exec(c"COMMIT"));
        if let Err(e) = saved {
            let _ = self.db.exec(c"ROLLBACK");
            return Err(e);
        }
        for s in self.subs {
            core.subs[s].clear()
        }
        Ok(())
    }
}

fn save_table(
    core: &Core,
    table: usize,
    sub: usize,
    since: u64,
    rows: &mut Stmt,
    history: &mut Stmt,
) -> Result<()> {
    let t = &core.tables[table];
    let (mut id, mut cells) = (Vec::with_capacity(16), Vec::new());
    for &slot in &core.subs[sub].dirty {
        let slot = slot as usize;
        id.clear();
        put_id(&mut id, t.ids[slot]);
        let v = t.hist[slot].last().unwrap();
        rows.bind_blob(1, &id)?;
        rows.bind_int(2, v.seq as i64)?;
        rows.bind_int(3, v.deleted as i64)?;
        for (c, x) in v.cells.iter().enumerate() {
            bind_value(rows, c as i32 + 4, x)?
        }
        rows.run()?;
        // Newest first, back to the last save.
        for w in t.hist[slot].iter().rev().take_while(|w| w.seq > since) {
            cells.clear();
            for c in &w.cells {
                put_value(&mut cells, c)
            }
            history.bind_int(1, table as i64)?;
            history.bind_blob(2, &id)?;
            history.bind_int(3, w.seq as i64)?;
            history.bind_int(4, w.tx.time as i64)?;
            history.bind_int(5, w.tx.node as i64)?;
            history.bind_blob(6, &cells)?;
            history.run()?;
        }
    }
    Ok(())
}

fn bind_value(st: &mut Stmt, i: i32, v: &Value) -> Result<()> {
    match v {
        Value::Null => st.bind_null(i),
        Value::Int(x) => st.bind_int(i, *x),
        Value::Str(s) => st.bind_text(i, s),
        Value::Set(_) => {
            let mut b = Vec::new();
            put_value(&mut b, v);
            st.bind_blob(i, &b)
        }
    }
}
