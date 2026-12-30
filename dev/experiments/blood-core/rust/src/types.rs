//! Values, schema, commits, and the per-column merge rules both sides share.
use std::cmp::Ordering;

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Int(i64),
    Str(String),
    Set(Vec<i64>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RowId {
    pub hi: u64,
    pub lo: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TxId {
    pub time: u64,
    pub node: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Strategy {
    LwwInt,
    LwwStr,
    Counter,
    GSet,
}

pub struct TableDef {
    pub cols: Vec<Strategy>,
    pub owner_col: Option<usize>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Base {
    None,
    Seq(u64),
    Own(u64),
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Kind {
    Insert,
    Update,
    Delete,
    Restore,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Cell {
    pub col: u32,
    pub val: Value,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Op {
    pub kind: Kind,
    pub table: u32,
    pub row: RowId,
    pub base: Base,
    pub cells: Vec<Cell>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Commit {
    pub id: TxId,
    pub author: u64,
    pub ops: Vec<Op>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Reject {
    UnknownTable,
    UnknownColumn,
    BadType,
    RowExists,
    RowMissing,
    Denied,
    CounterRange,
    Predecessor,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Fate {
    Accepted(u64),
    Rejected(Reject),
}

pub fn schema() -> Vec<TableDef> {
    use Strategy::*;
    vec![
        // issues: title, done, project, owner, votes, tags
        TableDef {
            cols: vec![LwwStr, LwwInt, LwwInt, LwwInt, Counter, GSet],
            owner_col: None,
        },
        // comments: body, issue, owner
        TableDef {
            cols: vec![LwwStr, LwwInt, LwwInt],
            owner_col: Some(2),
        },
    ]
}

fn rank(v: &Value) -> u8 {
    match v {
        Value::Null => 0,
        Value::Int(_) => 1,
        Value::Str(_) => 2,
        Value::Set(_) => 3,
    }
}
pub fn cmp_values(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Int(x), Value::Int(y)) => x.cmp(y),
        (Value::Str(x), Value::Str(y)) => x.as_bytes().cmp(y.as_bytes()),
        (Value::Set(x), Value::Set(y)) => x.cmp(y),
        _ => rank(a).cmp(&rank(b)),
    }
}
pub fn cmp_ids(a: RowId, b: RowId) -> Ordering {
    a.hi.cmp(&b.hi).then(a.lo.cmp(&b.lo))
}

/// Union of a held canonical set and written elements: sorted, no duplicates.
pub fn union(held: &[i64], mut written: Vec<i64>) -> Vec<i64> {
    written.sort_unstable();
    let mut out = Vec::with_capacity(held.len() + written.len());
    let (mut i, mut j) = (0, 0);
    while i < held.len() || j < written.len() {
        let x = if j >= written.len() || (i < held.len() && held[i] <= written[j]) {
            i += 1;
            held[i - 1]
        } else {
            j += 1;
            written[j - 1]
        };
        if out.last() != Some(&x) {
            out.push(x)
        }
    }
    out
}

/// Apply authored cells to an image: LWW cells replace, counters add, sets union.
pub fn put_cells(def: &TableDef, image: &mut [Value], cells: Vec<Cell>) -> Result<(), Reject> {
    for Cell { col, val } in cells {
        let c = col as usize;
        if c >= def.cols.len() {
            return Err(Reject::UnknownColumn);
        }
        match (def.cols[c], val) {
            (Strategy::LwwInt, v @ (Value::Int(_) | Value::Null)) => image[c] = v,
            (Strategy::LwwStr, v @ (Value::Str(_) | Value::Null)) => image[c] = v,
            (Strategy::Counter, Value::Int(d)) => {
                let held = if let Value::Int(h) = image[c] { h } else { 0 };
                image[c] = Value::Int(held.checked_add(d).ok_or(Reject::CounterRange)?);
            }
            (Strategy::GSet, Value::Set(w)) => {
                let merged = if let Value::Set(h) = &image[c] {
                    union(h, w)
                } else {
                    union(&[], w)
                };
                image[c] = Value::Set(merged);
            }
            _ => return Err(Reject::BadType),
        }
    }
    Ok(())
}
