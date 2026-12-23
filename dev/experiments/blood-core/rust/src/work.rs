//! Deterministic workloads. Each returns a checksum both languages must agree on.
use crate::{client::*, core::*, types::*, wire::*};

pub struct Rng(pub u64);
impl Rng {
    pub fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545F4914F6CDD1D) >> 11
    }
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}
pub struct Sum(pub u64);
impl Sum {
    pub fn new() -> Sum {
        Sum(0xcbf29ce484222325)
    }
    pub fn add(&mut self, v: u64) {
        self.0 = (self.0 ^ v).wrapping_mul(0x100000001b3)
    }
    pub fn bytes(&mut self, b: &[u8]) {
        for x in b {
            self.add(*x as u64)
        }
    }
    pub fn value(&mut self, v: &Value) {
        match v {
            Value::Null => self.add(0),
            Value::Int(x) => {
                self.add(1);
                self.add(*x as u64)
            }
            Value::Str(s) => {
                self.add(2);
                self.bytes(s.as_bytes())
            }
            Value::Set(xs) => {
                self.add(3);
                for x in xs {
                    self.add(*x as u64)
                }
            }
        }
    }
}

pub fn row_id(table: u64, n: u64) -> RowId {
    let mut r = Rng(n.wrapping_mul(0x9E3779B97F4A7C15) ^ (table + 1));
    RowId {
        hi: r.next(),
        lo: r.next() << 8 | table,
    }
}
pub fn text(r: &mut Rng, min: u64, span: u64) -> String {
    let n = min + r.below(span);
    let mut s = String::with_capacity(n as usize);
    for _ in 0..n {
        s.push((b'a' + r.below(26) as u8) as char)
    }
    s
}
fn cell(col: u32, val: Value) -> Cell {
    Cell { col, val }
}

pub const NODES: u64 = 32;
pub const PROJECTS: u64 = 64;

/// A stream of encoded commits from 32 writers, some of them invalid.
pub fn commits(n: u64, seed: u64) -> Vec<Vec<u8>> {
    let mut r = Rng(seed);
    let mut clocks = vec![0u64; NODES as usize + 1];
    let (mut issues, mut comments) = (0u64, 0u64);
    let mut all = Vec::with_capacity(n as usize);
    for _ in 0..n {
        let node = 1 + r.below(NODES);
        let time = clocks[node as usize] + 1;
        clocks[node as usize] = time;
        let mut ops = Vec::new();
        for _ in 0..1 + r.below(3) {
            let base = if time > 1 && r.below(20) == 0 {
                Base::Own(time - 1)
            } else {
                Base::None
            };
            let roll = r.below(100);
            let op = if issues < 100 || roll < 10 {
                issues += 1;
                let cells = vec![
                    cell(0, Value::Str(text(&mut r, 8, 40))),
                    cell(1, Value::Int(0)),
                    cell(2, Value::Int(r.below(PROJECTS) as i64)),
                    cell(3, Value::Int(node as i64)),
                    cell(4, Value::Int(1)),
                    cell(5, Value::Set(vec![r.below(50) as i64, r.below(50) as i64])),
                ];
                Op {
                    kind: Kind::Insert,
                    table: 0,
                    row: row_id(0, issues),
                    base,
                    cells,
                }
            } else if roll < 25 || comments == 0 {
                comments += 1;
                let cells = vec![
                    cell(0, Value::Str(text(&mut r, 20, 100))),
                    cell(1, Value::Int(r.below(issues) as i64)),
                    cell(2, Value::Int(node as i64)),
                ];
                Op {
                    kind: Kind::Insert,
                    table: 1,
                    row: row_id(1, comments),
                    base,
                    cells,
                }
            } else if roll < 28 {
                Op {
                    kind: Kind::Update,
                    table: 1,
                    row: row_id(1, 1 + r.below(comments)),
                    base,
                    cells: vec![cell(0, Value::Str(text(&mut r, 20, 100)))],
                }
            } else {
                // Later rows are a little past the end, so some updates miss.
                let row = row_id(0, 1 + r.below(issues + 1 + issues / 200));
                let (kind, cells) = match roll % 9 {
                    0 | 1 => (Kind::Update, vec![cell(0, Value::Str(text(&mut r, 8, 40)))]),
                    2 | 3 => (Kind::Update, vec![cell(1, Value::Int(r.below(2) as i64))]),
                    4 | 5 => (
                        Kind::Update,
                        vec![cell(4, Value::Int(r.below(5) as i64 - 2))],
                    ),
                    6 => (
                        Kind::Update,
                        vec![cell(5, Value::Set(vec![r.below(50) as i64]))],
                    ),
                    7 => (
                        Kind::Update,
                        vec![
                            cell(2, Value::Int(r.below(PROJECTS) as i64)),
                            cell(1, Value::Int(1)),
                        ],
                    ),
                    _ => (
                        if r.below(3) == 0 {
                            Kind::Delete
                        } else {
                            Kind::Restore
                        },
                        vec![],
                    ),
                };
                Op {
                    kind,
                    table: 0,
                    row,
                    base,
                    cells,
                }
            };
            ops.push(op);
        }
        let mut out = Vec::new();
        put_commit(
            &mut out,
            &Commit {
                id: TxId { time, node },
                author: node,
                ops,
            },
        );
        all.push(out);
    }
    all
}

pub fn ingest(core: &mut Core, all: &[Vec<u8>]) -> u64 {
    let mut accepted = 0;
    for b in all {
        if let Ok(c) = Reader::new(b).commit() {
            if let Fate::Accepted(_) = core.apply(c) {
                accepted += 1
            }
        }
    }
    accepted
}
pub fn state_sum(core: &Core) -> u64 {
    let mut s = Sum::new();
    s.add(core.seq);
    for t in &core.tables {
        for (i, h) in t.hist.iter().enumerate() {
            let v = h.last().unwrap();
            s.add(t.ids[i].hi);
            s.add(h.len() as u64);
            s.add(v.seq);
            s.add(v.deleted as u64);
            s.add(v.tx.time);
            s.add(v.author);
            for c in &v.cells {
                s.value(c)
            }
        }
    }
    s.0
}

pub fn subscribe_projects(core: &mut Core) {
    for p in 0..PROJECTS {
        core.subscribe(
            0,
            vec![Cond {
                col: 2,
                cmp: Cmp::Eq,
                val: Value::Int(p as i64),
            }],
        );
    }
}
/// Ingest while 64 live reads each get their changes every 64 commits.
pub fn fanout(core: &mut Core, all: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut msgs = Vec::new();
    for chunk in all.chunks(64) {
        ingest(core, chunk);
        for s in 0..core.subs.len() {
            let mut out = Vec::new();
            if core.drain(s, &mut out) > 0 {
                msgs.push(out)
            }
        }
    }
    msgs
}
pub fn replicate(msgs: &[Vec<u8>]) -> u64 {
    let mut c = Client::new(1, schema());
    let mut n = 0;
    for m in msgs {
        n += c.receive(m).unwrap_or(0) as u64
    }
    let mut s = Sum::new();
    s.add(n);
    s.add(c.settled[0].len() as u64);
    s.0
}
pub fn queries(core: &Core, n: u64) -> u64 {
    let mut s = Sum::new();
    for i in 0..n {
        let q = Query {
            table: 0,
            conds: vec![
                Cond {
                    col: 1,
                    cmp: Cmp::Eq,
                    val: Value::Int((i % 2) as i64),
                },
                Cond {
                    col: 4,
                    cmp: Cmp::Gt,
                    val: Value::Int((i % 3) as i64 - 1),
                },
            ],
            order: if i % 4 < 2 { 0 } else { 4 },
            desc: i % 3 == 0,
            limit: 50,
        };
        for slot in core.query(&q) {
            s.add(slot as u64)
        }
    }
    s.0
}
pub fn history(core: &Core, n: u64) -> u64 {
    let (mut r, mut s) = (Rng(77), Sum::new());
    let rows = core.tables[0].ids.len() as u64;
    for _ in 0..n {
        let slot = r.below(rows) as usize;
        let cut = 1 + r.below(core.seq);
        match core.at(0, slot, cut) {
            Some(v) => {
                s.add(v.seq);
                s.value(&v.cells[4])
            }
            None => s.add(0),
        }
    }
    s.0
}
/// A client writes optimistically; the authority's answers arrive 8 commits later.
pub fn round_trip(n: u64) -> u64 {
    let mut core = Core::new(schema());
    core.subscribe(0, vec![]);
    let mut client = Client::new(1, schema());
    let (mut r, mut s) = (Rng(99), Sum::new());
    let mut wire: Vec<Vec<u8>> = Vec::new();
    for i in 0..n {
        let op = if i < 500 {
            Op {
                kind: Kind::Insert,
                table: 0,
                row: row_id(0, i),
                base: Base::None,
                cells: vec![
                    cell(0, Value::Str(text(&mut r, 8, 40))),
                    cell(2, Value::Int(1)),
                    cell(4, Value::Int(0)),
                ],
            }
        } else {
            let cells = match r.below(3) {
                0 => vec![cell(0, Value::Str(text(&mut r, 8, 40)))],
                1 => vec![cell(4, Value::Int(1))],
                _ => vec![cell(5, Value::Set(vec![r.below(30) as i64]))],
            };
            Op {
                kind: Kind::Update,
                table: 0,
                row: row_id(0, r.below(40)),
                base: Base::None,
                cells,
            }
        };
        let row = op.row;
        let mut out = Vec::new();
        client.write(vec![op], &mut out).unwrap();
        wire.push(out);
        if let Some(img) = client.read(0, row) {
            s.value(&img.cells[0]);
            s.value(&img.cells[4])
        }
        if wire.len() == 8 {
            let mut times = Vec::new();
            for b in wire.drain(..) {
                if let Ok(c) = Reader::new(&b).commit() {
                    times.push(c.id.time);
                    core.apply(c);
                }
            }
            let mut rows = Vec::new();
            core.drain(0, &mut rows);
            let _ = client.receive(&rows);
            for t in times {
                client.settle(t)
            }
        }
    }
    s.add(client.pending.len() as u64);
    s.add(client.overlay[0].len() as u64);
    s.add(state_sum(&core));
    s.0
}

/// Everything at a small scale, for the Wasm build and as the cross-language check.
pub fn all(n: u64) -> u64 {
    let cs = commits(n, 42);
    let mut core = Core::new(schema());
    subscribe_projects(&mut core);
    let mut s = Sum::new();
    let msgs = fanout(&mut core, &cs);
    for m in &msgs {
        s.bytes(m)
    }
    s.add(state_sum(&core));
    s.add(replicate(&msgs));
    s.add(queries(&core, 20));
    s.add(history(&core, n));
    s.add(round_trip(n / 4));
    s.0
}
