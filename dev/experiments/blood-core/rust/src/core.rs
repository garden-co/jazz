//! The authority: validates commits, merges them in arrival order, keeps history, feeds live reads.
use crate::{map::Map, types::*, wire::*};
use std::cmp::Ordering;

#[derive(Clone)]
pub struct Version {
    pub seq: u64,
    pub tx: TxId,
    pub author: u64,
    pub deleted: bool,
    pub cells: Vec<Value>,
}
#[derive(Default)]
pub struct Table {
    pub index: Map<RowId, u32>,
    pub ids: Vec<RowId>,
    pub hist: Vec<Vec<Version>>,
}

#[derive(Clone, Copy, PartialEq)]
pub enum Cmp {
    Eq,
    Lt,
    Gt,
}
pub struct Cond {
    pub col: usize,
    pub cmp: Cmp,
    pub val: Value,
}
pub struct Query {
    pub table: usize,
    pub conds: Vec<Cond>,
    pub order: usize,
    pub desc: bool,
    pub limit: usize,
}
/// A live read. With `deleted`, changes to rows that were and stay deleted count too.
pub struct Sub {
    pub table: usize,
    pub conds: Vec<Cond>,
    deleted: bool,
    pub dirty: Vec<u32>,
    pub marked: Vec<bool>,
}

pub struct Core {
    pub schema: Vec<TableDef>,
    pub tables: Vec<Table>,
    pub seq: u64,
    pub fates: Map<TxId, Fate>,
    pub subs: Vec<Sub>,
}

struct Staged {
    table: usize,
    row: RowId,
    slot: Option<u32>,
    deleted: bool,
    cells: Vec<Value>,
}

fn matches(conds: &[Cond], cells: &[Value]) -> bool {
    conds
        .iter()
        .all(|c| match cmp_values(&cells[c.col], &c.val) {
            Ordering::Equal => c.cmp == Cmp::Eq,
            Ordering::Less => c.cmp == Cmp::Lt,
            Ordering::Greater => c.cmp == Cmp::Gt,
        })
}

impl Core {
    pub fn new(schema: Vec<TableDef>) -> Core {
        let tables = schema.iter().map(|_| Table::default()).collect();
        Core {
            schema,
            tables,
            seq: 0,
            fates: Map::default(),
            subs: Vec::new(),
        }
    }

    /// Decide a commit: all of its ops apply at one new position, or none do.
    pub fn apply(&mut self, c: Commit) -> Fate {
        if let Some(f) = self.fates.get(&c.id) {
            return *f;
        }
        let (id, author) = (c.id, c.author);
        let fate = match self.stage(c) {
            Ok(staged) => {
                self.seq += 1;
                self.install(id, author, staged);
                Fate::Accepted(self.seq)
            }
            Err(r) => Fate::Rejected(r),
        };
        self.fates.insert(id, fate);
        fate
    }

    fn stage(&self, c: Commit) -> Result<Vec<Staged>, Reject> {
        let mut staged: Vec<Staged> = Vec::with_capacity(c.ops.len());
        for op in c.ops {
            let t = op.table as usize;
            if t >= self.tables.len() {
                return Err(Reject::UnknownTable);
            }
            if let Base::Own(time) = op.base {
                let ok = time < c.id.time
                    && matches!(
                        self.fates.get(&TxId {
                            time,
                            node: c.id.node
                        }),
                        Some(Fate::Accepted(_))
                    );
                if !ok {
                    return Err(Reject::Predecessor);
                }
            }
            let (def, table) = (&self.schema[t], &self.tables[t]);
            let mut at = staged.iter().position(|s| s.table == t && s.row == op.row);
            if at.is_none() {
                if let Some(&slot) = table.index.get(&op.row) {
                    let v = table.hist[slot as usize].last().unwrap();
                    staged.push(Staged {
                        table: t,
                        row: op.row,
                        slot: Some(slot),
                        deleted: v.deleted,
                        cells: v.cells.clone(),
                    });
                    at = Some(staged.len() - 1);
                }
            }
            let i = match (op.kind, at) {
                (Kind::Insert, Some(_)) => return Err(Reject::RowExists),
                (Kind::Insert, None) => {
                    staged.push(Staged {
                        table: t,
                        row: op.row,
                        slot: None,
                        deleted: false,
                        cells: vec![Value::Null; def.cols.len()],
                    });
                    staged.len() - 1
                }
                (_, None) => return Err(Reject::RowMissing),
                (_, Some(i)) => {
                    if let Some(o) = def.owner_col {
                        if c.author != 0 && staged[i].cells[o] != Value::Int(c.author as i64) {
                            return Err(Reject::Denied);
                        }
                    }
                    i
                }
            };
            match op.kind {
                Kind::Delete => staged[i].deleted = true,
                Kind::Restore => staged[i].deleted = false,
                _ => {}
            }
            put_cells(def, &mut staged[i].cells, op.cells)?;
        }
        Ok(staged)
    }

    fn install(&mut self, tx: TxId, author: u64, staged: Vec<Staged>) {
        for s in staged {
            let table = &mut self.tables[s.table];
            let slot = match s.slot {
                Some(x) => x,
                None => {
                    let x = table.ids.len() as u32;
                    table.index.insert(s.row, x);
                    table.ids.push(s.row);
                    table.hist.push(Vec::new());
                    x
                }
            };
            let hist = &mut table.hist[slot as usize];
            for sub in &mut self.subs {
                if sub.table != s.table {
                    continue;
                }
                let after = sub.deleted || !s.deleted && matches(&sub.conds, &s.cells);
                let hit = after
                    || hist
                        .last()
                        .is_some_and(|v| !v.deleted && matches(&sub.conds, &v.cells));
                if hit {
                    sub.mark(slot)
                }
            }
            hist.push(Version {
                seq: self.seq,
                tx,
                author,
                deleted: s.deleted,
                cells: s.cells,
            });
        }
    }

    pub fn subscribe(&mut self, table: usize, conds: Vec<Cond>) -> usize {
        self.subs.push(Sub {
            table,
            conds,
            deleted: false,
            dirty: Vec::new(),
            marked: Vec::new(),
        });
        self.subs.len() - 1
    }
    /// Follow every change to a table, also to deleted rows.
    pub fn follow(&mut self, table: usize) -> usize {
        self.subs.push(Sub {
            table,
            conds: vec![],
            deleted: true,
            dirty: Vec::new(),
            marked: Vec::new(),
        });
        self.subs.len() - 1
    }

    /// Encode what changed for one live read since the last drain. Returns the number of rows.
    pub fn drain(&mut self, sub: usize, out: &mut Vec<u8>) -> usize {
        let sub = &mut self.subs[sub];
        let table = &self.tables[sub.table];
        put_var(out, sub.table as u64);
        put_var(out, sub.dirty.len() as u64);
        for &slot in &sub.dirty {
            let v = table.hist[slot as usize].last().unwrap();
            put_id(out, table.ids[slot as usize]);
            put_var(out, v.seq);
            if !v.deleted && matches(&sub.conds, &v.cells) {
                out.push(1);
                put_var(out, v.cells.len() as u64);
                for c in &v.cells {
                    put_value(out, c)
                }
            } else {
                out.push(0)
            }
        }
        let n = sub.dirty.len();
        sub.clear();
        n
    }

    /// Slots of the matching live rows in order, ties broken by row id.
    pub fn query(&self, q: &Query) -> Vec<u32> {
        let t = &self.tables[q.table];
        let mut hits: Vec<u32> = Vec::new();
        for slot in 0..t.hist.len() {
            let v = t.hist[slot].last().unwrap();
            if !v.deleted && matches(&q.conds, &v.cells) {
                hits.push(slot as u32)
            }
        }
        let order = |&a: &u32, &b: &u32| {
            let (x, y) = (
                &t.hist[a as usize].last().unwrap().cells[q.order],
                &t.hist[b as usize].last().unwrap().cells[q.order],
            );
            let o = cmp_values(x, y);
            (if q.desc { o.reverse() } else { o })
                .then_with(|| cmp_ids(t.ids[a as usize], t.ids[b as usize]))
        };
        hits.sort_unstable_by(order);
        hits.truncate(q.limit);
        hits
    }

    /// The version of a row as of position `cut`.
    pub fn at(&self, table: usize, slot: usize, cut: u64) -> Option<&Version> {
        let h = &self.tables[table].hist[slot];
        let (mut lo, mut hi) = (0, h.len());
        while lo < hi {
            let mid = (lo + hi) / 2;
            if h[mid].seq <= cut {
                lo = mid + 1
            } else {
                hi = mid
            }
        }
        if lo == 0 { None } else { Some(&h[lo - 1]) }
    }
}

impl Sub {
    fn mark(&mut self, slot: u32) {
        let s = slot as usize;
        if s >= self.marked.len() {
            self.marked.resize(s + 1, false)
        }
        if !self.marked[s] {
            self.marked[s] = true;
            self.dirty.push(slot)
        }
    }
    /// Forget the changes noted so far.
    pub fn clear(&mut self) {
        for slot in self.dirty.drain(..) {
            self.marked[slot as usize] = false
        }
    }
}
