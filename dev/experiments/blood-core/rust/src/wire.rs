//! Compact wire format: LEB128 varints, zigzag ints, length-prefixed strings. Decoding is bounded.
use crate::types::*;

#[derive(Debug, PartialEq)]
pub struct Malformed;
type R<T> = Result<T, Malformed>;

pub fn put_var(out: &mut Vec<u8>, mut x: u64) {
    while x >= 128 {
        out.push(x as u8 & 127 | 128);
        x >>= 7
    }
    out.push(x as u8)
}
pub fn put_int(out: &mut Vec<u8>, x: i64) {
    put_var(out, ((x << 1) ^ (x >> 63)) as u64)
}
pub fn put_id(out: &mut Vec<u8>, r: RowId) {
    out.extend_from_slice(&r.hi.to_le_bytes());
    out.extend_from_slice(&r.lo.to_le_bytes())
}
pub fn put_value(out: &mut Vec<u8>, v: &Value) {
    match v {
        Value::Null => out.push(0),
        Value::Int(x) => {
            out.push(1);
            put_int(out, *x)
        }
        Value::Str(s) => {
            out.push(2);
            put_var(out, s.len() as u64);
            out.extend_from_slice(s.as_bytes())
        }
        Value::Set(xs) => {
            out.push(3);
            put_var(out, xs.len() as u64);
            for x in xs {
                put_int(out, *x)
            }
        }
    }
}
pub fn put_commit(out: &mut Vec<u8>, c: &Commit) {
    put_var(out, c.id.time);
    put_var(out, c.id.node);
    put_var(out, c.author);
    put_var(out, c.ops.len() as u64);
    for op in &c.ops {
        out.push(match op.kind {
            Kind::Insert => 0,
            Kind::Update => 1,
            Kind::Delete => 2,
            Kind::Restore => 3,
        });
        put_var(out, op.table as u64);
        put_id(out, op.row);
        match op.base {
            Base::None => out.push(0),
            Base::Seq(s) => {
                out.push(1);
                put_var(out, s)
            }
            Base::Own(t) => {
                out.push(2);
                put_var(out, t)
            }
        }
        put_var(out, op.cells.len() as u64);
        for c in &op.cells {
            put_var(out, c.col as u64);
            put_value(out, &c.val)
        }
    }
}

pub struct Reader<'a> {
    pub data: &'a [u8],
    pub at: usize,
}
impl<'a> Reader<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Reader { data, at: 0 }
    }
    pub fn byte(&mut self) -> R<u8> {
        let b = *self.data.get(self.at).ok_or(Malformed)?;
        self.at += 1;
        Ok(b)
    }
    pub fn var(&mut self) -> R<u64> {
        let (mut x, mut shift) = (0u64, 0u32);
        loop {
            let b = self.byte()?;
            if shift == 63 && b > 1 {
                return Err(Malformed);
            }
            x |= ((b & 127) as u64) << shift;
            if b < 128 {
                return Ok(x);
            }
            shift += 7;
        }
    }
    /// A count of items that take at least one byte each, so it cannot exceed what is left.
    pub fn count(&mut self) -> R<usize> {
        let n = self.var()?;
        if n > (self.data.len() - self.at) as u64 {
            return Err(Malformed);
        }
        Ok(n as usize)
    }
    pub fn int(&mut self) -> R<i64> {
        let z = self.var()?;
        Ok((z >> 1) as i64 ^ -((z & 1) as i64))
    }
    fn fixed(&mut self) -> R<u64> {
        let b = self.data.get(self.at..self.at + 8).ok_or(Malformed)?;
        self.at += 8;
        Ok(u64::from_le_bytes(b.try_into().unwrap()))
    }
    pub fn id(&mut self) -> R<RowId> {
        Ok(RowId {
            hi: self.fixed()?,
            lo: self.fixed()?,
        })
    }
    pub fn small(&mut self) -> R<u32> {
        u32::try_from(self.var()?).map_err(|_| Malformed)
    }
    pub fn value(&mut self) -> R<Value> {
        Ok(match self.byte()? {
            0 => Value::Null,
            1 => Value::Int(self.int()?),
            2 => {
                let n = self.count()?;
                let s =
                    std::str::from_utf8(&self.data[self.at..self.at + n]).map_err(|_| Malformed)?;
                self.at += n;
                Value::Str(s.to_owned())
            }
            3 => {
                let n = self.count()?;
                let mut xs = Vec::with_capacity(n);
                for _ in 0..n {
                    xs.push(self.int()?)
                }
                Value::Set(xs)
            }
            _ => return Err(Malformed),
        })
    }
    pub fn commit(&mut self) -> R<Commit> {
        let id = TxId {
            time: self.var()?,
            node: self.var()?,
        };
        let author = self.var()?;
        let n = self.count()?;
        let mut ops = Vec::with_capacity(n);
        for _ in 0..n {
            let kind = match self.byte()? {
                0 => Kind::Insert,
                1 => Kind::Update,
                2 => Kind::Delete,
                3 => Kind::Restore,
                _ => return Err(Malformed),
            };
            let table = self.small()?;
            let row = self.id()?;
            let base = match self.byte()? {
                0 => Base::None,
                1 => Base::Seq(self.var()?),
                2 => Base::Own(self.var()?),
                _ => return Err(Malformed),
            };
            let m = self.count()?;
            let mut cells = Vec::with_capacity(m);
            for _ in 0..m {
                cells.push(Cell {
                    col: self.small()?,
                    val: self.value()?,
                })
            }
            ops.push(Op {
                kind,
                table,
                row,
                base,
                cells,
            });
        }
        if self.at != self.data.len() {
            return Err(Malformed);
        }
        Ok(Commit { id, author, ops })
    }
}
