//! A client replica: settled rows from the authority, with its own pending writes replayed on top.
use crate::{map::Map, types::*, wire::*};

#[derive(Clone)]
pub struct Image {
    pub seq: u64,
    pub live: bool,
    pub cells: Vec<Value>,
}
pub struct Client {
    pub node: u64,
    clock: u64,
    schema: Vec<TableDef>,
    pub settled: Vec<Map<RowId, Image>>,
    pub overlay: Vec<Map<RowId, Image>>,
    pub pending: Vec<Commit>,
}

fn replay(def: &TableDef, img: &mut Image, op: &Op) -> Result<(), Reject> {
    match op.kind {
        Kind::Delete => img.live = false,
        Kind::Insert | Kind::Restore => img.live = true,
        Kind::Update => {}
    }
    put_cells(def, &mut img.cells, op.cells.clone())
}

impl Client {
    pub fn new(node: u64, schema: Vec<TableDef>) -> Client {
        let n = schema.len();
        Client {
            node,
            clock: 0,
            schema,
            settled: (0..n).map(|_| Map::default()).collect(),
            overlay: (0..n).map(|_| Map::default()).collect(),
            pending: Vec::new(),
        }
    }

    pub fn read(&self, table: usize, row: RowId) -> Option<&Image> {
        self.overlay[table]
            .get(&row)
            .or_else(|| self.settled[table].get(&row))
            .filter(|i| i.live)
    }

    /// Write locally at once; `out` gets the commit to upload. A write this client can already
    /// tell is wrong fails, and leaves nothing behind.
    pub fn write(&mut self, mut ops: Vec<Op>, out: &mut Vec<u8>) -> Result<(), Reject> {
        if ops.iter().any(|o| o.table as usize >= self.schema.len()) {
            return Err(Reject::UnknownTable);
        }
        for op in &mut ops {
            let t = op.table as usize;
            op.base = match self.latest_pending(op.table, op.row) {
                Some(time) => Base::Own(time),
                None => self.settled[t]
                    .get(&op.row)
                    .map_or(Base::None, |i| Base::Seq(i.seq)),
            };
        }
        for op in &ops {
            let (t, def) = (op.table as usize, &self.schema[op.table as usize]);
            let settled = &self.settled[t];
            let img = self.overlay[t].entry(op.row).or_insert_with(|| {
                settled.get(&op.row).cloned().unwrap_or_else(|| Image {
                    seq: 0,
                    live: false,
                    cells: vec![Value::Null; def.cols.len()],
                })
            });
            if let Err(reason) = replay(def, img, op) {
                for op in &ops {
                    self.rebuild(op.table as usize, op.row)
                }
                return Err(reason);
            }
        }
        self.clock += 1;
        let c = Commit {
            id: TxId {
                time: self.clock,
                node: self.node,
            },
            author: self.node,
            ops,
        };
        put_commit(out, &c);
        self.pending.push(c);
        Ok(())
    }

    fn latest_pending(&self, table: u32, row: RowId) -> Option<u64> {
        self.pending
            .iter()
            .rev()
            .find(|c| c.ops.iter().any(|o| o.table == table && o.row == row))
            .map(|c| c.id.time)
    }

    /// Install authority rows. Rows with pending writes get their overlay rebuilt.
    pub fn receive(&mut self, msg: &[u8]) -> Result<usize, Malformed> {
        let mut r = Reader::new(msg);
        let t = r.small()? as usize;
        if t >= self.schema.len() {
            return Err(Malformed);
        }
        let n = r.count()?;
        for _ in 0..n {
            let row = r.id()?;
            let seq = r.var()?;
            let live = r.byte()? == 1;
            let mut cells = Vec::new();
            if live {
                let m = r.count()?;
                if m != self.schema[t].cols.len() {
                    return Err(Malformed);
                }
                cells.reserve_exact(m);
                for _ in 0..m {
                    cells.push(r.value()?)
                }
            } else {
                cells.resize(self.schema[t].cols.len(), Value::Null)
            }
            self.settled[t].insert(row, Image { seq, live, cells });
            if self.overlay[t].contains_key(&row) {
                self.rebuild(t, row)
            }
        }
        Ok(n)
    }

    /// The authority decided this client's commit `time`.
    pub fn settle(&mut self, time: u64) {
        let Some(i) = self.pending.iter().position(|c| c.id.time == time) else {
            return;
        };
        let c = self.pending.remove(i);
        for op in &c.ops {
            self.rebuild(op.table as usize, op.row)
        }
    }

    fn rebuild(&mut self, t: usize, row: RowId) {
        let def = &self.schema[t];
        let mut img: Option<Image> = None;
        for c in &self.pending {
            for op in &c.ops {
                if op.table as usize != t || op.row != row {
                    continue;
                }
                let img = img.get_or_insert_with(|| {
                    self.settled[t].get(&row).cloned().unwrap_or_else(|| Image {
                        seq: 0,
                        live: false,
                        cells: vec![Value::Null; def.cols.len()],
                    })
                });
                // A write that no longer fits shows as far as it applied, until it is rejected.
                let _ = replay(def, img, op);
            }
        }
        match img {
            Some(i) => {
                self.overlay[t].insert(row, i);
            }
            None => {
                self.overlay[t].remove(&row);
            }
        }
    }
}
