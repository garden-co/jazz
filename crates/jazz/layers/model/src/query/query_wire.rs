//! Postcard v0 starts with a UTF-8 table name. jazz.query.v1 starts with an
//! invalid UTF-8 marker and a version, then the v0 fields and an extension block.
use super::*;
use serde::de::{Error as _, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_bytes::{ByteBuf, Bytes};
use std::fmt;

const MARKER: &[u8] = b"\xffQ";
const VERSION: u8 = 1;
const AFTER: u32 = 1;

impl Serialize for Query {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            return Query::serialize(self, serializer);
        }
        let relation = self
            .relation
            .as_ref()
            .map(relation_query_to_wire)
            .transpose()
            .map_err(serde::ser::Error::custom)?;
        let base = (
            &self.table,
            &self.filters,
            &self.joins,
            &self.flat_join,
            &self.policy_branches,
            &self.reachable,
            &self.inherits,
            &self.includes,
            &self.array_subqueries,
            &self.select,
            &self.order_by,
            &self.aggregate,
            self.limit,
            self.offset,
            relation,
            &self.partial,
        );
        let Some(cursor) = &self.after else {
            return base.serialize(serializer);
        };
        let payload = postcard::to_allocvec(cursor).map_err(serde::ser::Error::custom)?;
        let extensions = postcard::to_allocvec(&(AFTER, Bytes::new(&payload)))
            .map_err(serde::ser::Error::custom)?;
        (Bytes::new(MARKER), VERSION, base, Bytes::new(&extensions)).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Query {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if deserializer.is_human_readable() {
            return Query::deserialize(deserializer);
        }
        // Postcard tuples have no length prefix. The visitor consumes exactly
        // the fields for this version, even when another value follows the query.
        deserializer.deserialize_tuple(19, QueryVisitor)
    }
}

struct QueryVisitor;

impl<'de> Visitor<'de> for QueryVisitor {
    type Value = Query;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a Jazz Postcard query")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Query, A::Error> {
        let header: ByteBuf = field(&mut seq)?;
        let versioned = header.as_ref() == MARKER;
        let table = if versioned {
            let version: u8 = field(&mut seq)?;
            if version != VERSION {
                return Err(A::Error::custom(format!(
                    "unsupported Jazz query version {version}"
                )));
            }
            field(&mut seq)?
        } else {
            String::from_utf8(header.into_vec()).map_err(A::Error::custom)?
        };
        Ok(Query {
            table,
            filters: field(&mut seq)?,
            joins: field(&mut seq)?,
            flat_join: field(&mut seq)?,
            policy_branches: field(&mut seq)?,
            reachable: field(&mut seq)?,
            inherits: field(&mut seq)?,
            includes: field(&mut seq)?,
            array_subqueries: field(&mut seq)?,
            select: field(&mut seq)?,
            order_by: field(&mut seq)?,
            aggregate: field(&mut seq)?,
            limit: field(&mut seq)?,
            offset: field(&mut seq)?,
            relation: field::<Option<WireRelationQuery>, _>(&mut seq)?
                .map(relation_query_from_wire)
                .transpose()
                .map_err(A::Error::custom)?,
            partial: field(&mut seq)?,
            after: if versioned {
                let extensions: ByteBuf = field(&mut seq)?;
                decode_after(&extensions).map_err(A::Error::custom)?
            } else {
                None
            },
        })
    }
}

fn field<'de, T: Deserialize<'de>, A: SeqAccess<'de>>(seq: &mut A) -> Result<T, A::Error> {
    seq.next_element()?
        .ok_or_else(|| A::Error::custom("incomplete Jazz query"))
}

fn decode_after(mut bytes: &[u8]) -> Result<Option<Box<Cursor>>, String> {
    let mut after = None;
    while !bytes.is_empty() {
        let ((tag, payload), rest) =
            postcard::take_from_bytes::<(u32, &[u8])>(bytes).map_err(|err| err.to_string())?;
        match tag {
            AFTER if after.is_none() => {
                let (cursor, trailing) =
                    postcard::take_from_bytes(payload).map_err(|err| err.to_string())?;
                if !trailing.is_empty() {
                    return Err("trailing cursor bytes".into());
                }
                after = Some(cursor);
            }
            AFTER => return Err("invalid or duplicate after field".into()),
            _ => return Err(format!("unsupported query field {tag}")),
        }
        bytes = rest;
    }
    Ok(after)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Alice reads old and extended queries in the same message. This checks
    /// byte framing directly because consuming the next field would corrupt the parent.
    #[test]
    fn nested_query_versions_leave_the_following_field_intact() {
        let old = Query::from("tasks").limit(7);
        let mut new = old.clone();
        new.after = Some(Box::default());
        let message = (old.clone(), new, old, 42_u8);
        let bytes = postcard::to_allocvec(&message).unwrap();
        let (decoded, rest) = postcard::take_from_bytes(&bytes).unwrap();
        assert_eq!(message, decoded);
        assert!(rest.is_empty());
    }

    /// Alice rejects unknown or malformed query extensions. Hand-built bytes
    /// cover messages that the current encoder cannot produce.
    #[test]
    fn unknown_or_malformed_query_extensions_are_rejected() {
        let base = postcard::to_allocvec(&Query::from("tasks")).unwrap();
        let message = |version, extensions: &[u8]| {
            let mut bytes = vec![2, 0xff, b'Q', version];
            bytes.extend_from_slice(&base);
            bytes.extend(postcard::to_allocvec(Bytes::new(extensions)).unwrap());
            bytes
        };
        let extended = message(1, &[1, 1, 0]);
        assert!(
            postcard::from_bytes::<Query>(&extended)
                .unwrap()
                .after
                .is_some()
        );
        for bytes in [
            message(2, &[]),                          // unknown version
            message(1, &[1, 1, 0, 2, 2, 0xaa, 0xbb]), // unknown even tag after a known tag
            message(1, &[3, 0]),                      // unknown odd tag
            message(1, &[1, 1]),                      // truncated payload
            message(1, &[1, 1, 0, 1, 1, 0]),          // duplicate after
            message(1, &[1, 1, 1]),                   // malformed after
        ] {
            assert!(postcard::from_bytes::<Query>(&bytes).is_err());
        }
        // v0 begins by decoding the table as a String.
        assert!(postcard::take_from_bytes::<String>(&extended).is_err());
    }
}
