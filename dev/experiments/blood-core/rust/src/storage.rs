//! The storage workloads: plain SQL, and a core that saves its rows and history.
use crate::{core::*, saver::*, sqlite::*, types::*, wire::*, work::*};
use std::{ffi::CStr, time::Instant};

fn mix(h: u64, v: u64) -> u64 {
    (h ^ v).wrapping_mul(0x100000001b3)
}

/// How long each part took, in nanoseconds, and a checksum of what was read.
pub struct Times {
    pub write: u128,
    pub get: u128,
    pub list: u128,
    pub sum: u64,
}

/// Durable enough for a server: a write-ahead log, synced at checkpoints.
pub fn use_wal(db: &Db) -> Result<()> {
    db.exec(c"PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA cache_size=-65536;")
}

/// SQL only: 50,000 upserts in 500 transactions, 50,000 lookups, and 2,000 sorted lists.
pub fn plain(db: &Db) -> Result<Times> {
    db.exec(c"
        CREATE TABLE issues(id BLOB PRIMARY KEY, seq INTEGER, title TEXT, done INTEGER, project INTEGER, votes INTEGER) WITHOUT ROWID;
        CREATE INDEX by_project ON issues(project, title);")?;
    let mut r = Rng(42);
    let t = Instant::now();
    upserts(db, &mut r)?;
    let write = t.elapsed().as_nanos();
    let t = Instant::now();
    let found = lookups(db, &mut r)?;
    let get = t.elapsed().as_nanos();
    let t = Instant::now();
    let sum = lists(
        db,
        c"SELECT id, title FROM issues WHERE project=?1 AND done=?2 ORDER BY title LIMIT 50",
        found,
    )?;
    Ok(Times {
        write,
        get,
        list: t.elapsed().as_nanos(),
        sum,
    })
}
fn key(n: u64, out: &mut Vec<u8>) {
    out.clear();
    put_id(out, row_id(0, n))
}
fn upserts(db: &Db, r: &mut Rng) -> Result<()> {
    let mut st = db.prepare(c"
        INSERT INTO issues VALUES(?1,?2,?3,?4,?5,?6)
        ON CONFLICT(id) DO UPDATE SET seq=excluded.seq, title=excluded.title, done=excluded.done, votes=votes+excluded.votes")?;
    let mut id = Vec::with_capacity(16);
    for tx in 0..500 {
        db.exec(c"BEGIN")?;
        for _ in 0..100 {
            key(r.below(20_000), &mut id);
            st.bind_blob(1, &id)?;
            st.bind_int(2, tx)?;
            st.bind_text(3, &text(r, 8, 40))?;
            st.bind_int(4, r.below(2) as i64)?;
            st.bind_int(5, r.below(64) as i64)?;
            st.bind_int(6, 1)?;
            st.run()?;
        }
        db.exec(c"COMMIT")?;
    }
    Ok(())
}
fn lookups(db: &Db, r: &mut Rng) -> Result<u64> {
    let mut st = db.prepare(c"SELECT seq, title, votes FROM issues WHERE id=?1")?;
    let (mut id, mut title) = (Vec::with_capacity(16), Vec::new());
    let mut h = Sum::new().0;
    for _ in 0..50_000 {
        key(r.below(22_000), &mut id);
        st.bind_blob(1, &id)?;
        if st.step()? {
            st.column_into(1, &mut title);
            h = mix(
                mix(mix(h, st.column_int(0) as u64), title.len() as u64),
                st.column_int(2) as u64,
            );
        } else {
            h = mix(h, 0)
        }
        st.reset()?;
    }
    Ok(h)
}
/// Run the list query for 2,000 combinations of project and done.
fn lists(db: &Db, sql: &CStr, mut h: u64) -> Result<u64> {
    let mut st = db.prepare(sql)?;
    let (mut id, mut title) = (Vec::with_capacity(16), Vec::new());
    for i in 0..2000 {
        st.bind_int(1, i % 64)?;
        st.bind_int(2, i % 2)?;
        while st.step()? {
            st.column_into(0, &mut id);
            st.column_into(1, &mut title);
            h = mix(mix(h, id[0] as u64), title.len() as u64);
        }
        st.reset()?;
    }
    Ok(h)
}

/// The core decides every commit; each batch of 64 is saved in one SQLite transaction.
pub fn ingest_saved(db: &Db, core: &mut Core, all: &[Vec<u8>]) -> Result<()> {
    let mut saver = Saver::open(db, core)?;
    for chunk in all.chunks(64) {
        let since = core.seq;
        ingest(core, chunk);
        saver.save(core, since)?;
    }
    Ok(())
}
/// The lists of issues that aren't deleted, from the saved rows.
pub fn saved_lists(db: &Db, start: u64) -> Result<u64> {
    lists(db, c"SELECT id, title FROM issues WHERE project=?1 AND done=?2 AND deleted=0 ORDER BY title LIMIT 50", start)
}
/// A checksum over the saved history.
pub fn history_sum(db: &Db, mut h: u64) -> Result<u64> {
    let mut st = db.prepare(c"SELECT count(*), sum(seq), sum(length(cells)) FROM history")?;
    if st.step()? {
        for i in 0..3 {
            h = mix(h, st.column_int(i) as u64)
        }
    }
    Ok(h)
}
/// Save `all` through a new core, then read the lists back.
pub fn durable(db: &Db, all: &[Vec<u8>]) -> Result<Times> {
    let mut core = Core::new(schema());
    let t = Instant::now();
    ingest_saved(db, &mut core, all)?;
    let write = t.elapsed().as_nanos();
    let state = state_sum(&core);
    let t = Instant::now();
    let listed = saved_lists(db, state)?;
    let list = t.elapsed().as_nanos();
    Ok(Times {
        write,
        get: 0,
        list,
        sum: history_sum(db, listed)?,
    })
}
