//! The protocol's canonical JSON (`E2EE_PROTOCOL.md`
//! §6.2): ECMAScript `JSON.stringify` output as UTF-8, without whitespace,
//! with object keys sorted by UTF-16 code unit, absent fields dropped,
//! bytes as arrays of numbers and big integers as decimal strings.
//! `B(f, x) = UTF8(json(canonical([f, x])))`.
//!
//! Parsing accepts JSON text of these shapes only (no whitespace, no
//! fractions or exponents, no negative numbers); a decoder then rebuilds the
//! record and refuses input whose canonical encoding differs from it. A
//! document of records is parsed into its parts with
//! [`parse_object_parts`] and [`parse_array_parts`], which also accept
//! whitespace, so that each record is checked on its own.

use super::error::{ProtocolError, ProtocolResult};
use super::json;

/// The largest integer ECMAScript represents exactly; larger numbers are
/// written as decimal strings.
pub(crate) const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
/// Nesting deeper than any record of the store is refused.
const MAX_DEPTH: usize = 16;
/// A delivery map has three array levels: pairs, each pair, and its bytes.
const MAX_LIST_DEPTH: usize = 3;

/// A JSON value of the shapes the protocol uses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Value {
    Bool(bool),
    Number(u64),
    String(String),
    Array(Vec<Value>),
    /// Fields in canonical order; built only by [`Value::object`] or the
    /// parser.
    Object(Vec<(String, Value)>),
}

pub(super) fn invalid<T>(what: &'static str) -> ProtocolResult<T> {
    Err(ProtocolError::InvalidRecord(what))
}

impl Value {
    pub(crate) fn string(value: &str) -> Self {
        Self::String(value.to_owned())
    }

    /// A byte string: an array of numbers.
    pub(crate) fn bytes(value: &[u8]) -> Self {
        Self::Array(
            value
                .iter()
                .map(|byte| Self::Number((*byte).into()))
                .collect(),
        )
    }

    /// An object of the present fields, keys sorted by UTF-16 code unit.
    pub(crate) fn object(fields: Vec<(&str, Option<Value>)>) -> Self {
        let mut fields: Vec<(String, Value)> = fields
            .into_iter()
            .filter_map(|(name, value)| Some((name.to_owned(), value?)))
            .collect();
        fields.sort_by(|a, b| json::utf16_cmp(&a.0, &b.0));
        Self::Object(fields)
    }

    fn push(&self, out: &mut String) -> ProtocolResult<()> {
        match self {
            Self::Bool(value) => out.push_str(if *value { "true" } else { "false" }),
            Self::Number(value) if *value <= MAX_SAFE_INTEGER => out.push_str(&value.to_string()),
            Self::Number(_) => return invalid("number beyond the safe integer range"),
            Self::String(value) => json::push_string(out, value),
            Self::Array(items) => {
                out.push('[');
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    item.push(out)?;
                }
                out.push(']');
            }
            Self::Object(fields) => {
                out.push('{');
                for (index, (name, value)) in fields.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    json::push_string(out, name);
                    out.push(':');
                    value.push(out)?;
                }
                out.push('}');
            }
        }
        Ok(())
    }

    /// `json(canonical(self))` as UTF-8.
    pub(crate) fn encode(&self) -> ProtocolResult<Vec<u8>> {
        let mut out = String::new();
        self.push(&mut out)?;
        Ok(out.into_bytes())
    }

    /// The field `name` of an object.
    pub(crate) fn field(&self, name: &str) -> Option<&Value> {
        match self {
            Self::Object(fields) => fields
                .iter()
                .find(|(field, _)| field == name)
                .map(|(_, value)| value),
            _ => None,
        }
    }

    pub(crate) fn as_str(&self) -> ProtocolResult<&str> {
        match self {
            Self::String(value) => Ok(value),
            _ => invalid("expected a string"),
        }
    }

    pub(crate) fn as_number(&self) -> ProtocolResult<u64> {
        match self {
            Self::Number(value) => Ok(*value),
            _ => invalid("expected a number"),
        }
    }

    pub(crate) fn as_array(&self) -> ProtocolResult<&[Value]> {
        match self {
            Self::Array(items) => Ok(items),
            _ => invalid("expected an array"),
        }
    }

    /// A byte string: an array of numbers 0–255.
    pub(crate) fn as_bytes(&self) -> ProtocolResult<Vec<u8>> {
        self.as_array()?
            .iter()
            .map(|item| match item {
                Self::Number(byte) => u8::try_from(*byte)
                    .map_err(|_| ProtocolError::InvalidRecord("byte out of range")),
                _ => invalid("expected a byte"),
            })
            .collect()
    }
}

/// A borrowed value of the same shapes as [`Value`], for encoding records
/// without copying them: a byte string is one node, not one per byte. Its
/// encoding is exactly that of the equal [`Value`].
#[derive(Debug, Clone)]
pub(crate) enum Ref<'a> {
    Bool(bool),
    Number(u64),
    /// A number written as a decimal string, as big integers are.
    Decimal(u64),
    /// A value already encoded canonically, written as it is.
    Encoded(&'a [u8]),
    String(&'a str),
    /// A byte string: encoded as an array of numbers.
    Bytes(&'a [u8]),
    Array(Vec<Ref<'a>>),
    /// Fields in canonical order; built only by [`Ref::object`].
    Object(Vec<(&'a str, Ref<'a>)>),
}

/// The decimal text of every byte, so that a byte string encodes without
/// formatting each number.
const BYTE_DIGITS: [(u8, [u8; 3]); 256] = {
    let mut table = [(0, [0; 3]); 256];
    let mut byte = 0;
    while byte < 256 {
        let digits = [
            b'0' + (byte / 100) as u8,
            b'0' + (byte / 10 % 10) as u8,
            b'0' + (byte % 10) as u8,
        ];
        let skip = if byte >= 100 {
            0
        } else if byte >= 10 {
            1
        } else {
            2
        };
        table[byte] = ((3 - skip) as u8, digits);
        byte += 1;
    }
    table
};

impl<'a> Ref<'a> {
    pub(crate) fn string(value: &'a str) -> Self {
        Self::String(value)
    }

    pub(crate) fn bytes(value: &'a [u8]) -> Self {
        Self::Bytes(value)
    }

    /// An object of the present fields, keys sorted by UTF-16 code unit.
    pub(crate) fn object(fields: Vec<(&'a str, Option<Ref<'a>>)>) -> Self {
        let mut fields: Vec<(&'a str, Ref<'a>)> = fields
            .into_iter()
            .filter_map(|(name, value)| Some((name, value?)))
            .collect();
        fields.sort_by(|a, b| json::utf16_cmp(a.0, b.0));
        Self::Object(fields)
    }

    fn push(&self, out: &mut Vec<u8>) -> ProtocolResult<()> {
        match self {
            Self::Number(value) if *value <= MAX_SAFE_INTEGER => {
                out.extend_from_slice(value.to_string().as_bytes());
            }
            Self::Number(_) => return invalid("number beyond the safe integer range"),
            Self::Bool(value) => out.extend_from_slice(if *value { b"true" } else { b"false" }),
            Self::Decimal(value) => {
                out.push(b'"');
                out.extend_from_slice(value.to_string().as_bytes());
                out.push(b'"');
            }
            Self::String(value) => push_string(out, value),
            Self::Encoded(bytes) => out.extend_from_slice(bytes),
            Self::Bytes(bytes) => {
                out.reserve(bytes.len() * 4 + 2);
                out.push(b'[');
                for (index, byte) in bytes.iter().enumerate() {
                    if index > 0 {
                        out.push(b',');
                    }
                    let (len, digits) = &BYTE_DIGITS[usize::from(*byte)];
                    out.extend_from_slice(&digits[3 - usize::from(*len)..]);
                }
                out.push(b']');
            }
            Self::Array(items) => {
                out.push(b'[');
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        out.push(b',');
                    }
                    item.push(out)?;
                }
                out.push(b']');
            }
            Self::Object(fields) => {
                out.push(b'{');
                for (index, (name, value)) in fields.iter().enumerate() {
                    if index > 0 {
                        out.push(b',');
                    }
                    push_string(out, name);
                    out.push(b':');
                    value.push(out)?;
                }
                out.push(b'}');
            }
        }
        Ok(())
    }

    /// `json(canonical(self))` as UTF-8.
    pub(crate) fn encode(&self) -> ProtocolResult<Vec<u8>> {
        let mut out = Vec::new();
        self.push(&mut out)?;
        Ok(out)
    }

    /// Whether [`Self::encode`] succeeds and gives exactly `expected`,
    /// encoded into a buffer of about that size from the start.
    pub(crate) fn encodes_as(&self, expected: &[u8]) -> bool {
        // Room for the most a byte array reserves past its own encoding.
        let mut out = Vec::with_capacity(expected.len() + 64 * 1024);
        self.push(&mut out).is_ok() && out == expected
    }
}

/// [`json::push_string`] onto bytes; a string with nothing to escape is
/// copied as it is.
fn push_string(out: &mut Vec<u8>, value: &str) {
    if value
        .bytes()
        .all(|byte| byte >= 0x20 && byte != b'"' && byte != b'\\')
    {
        out.push(b'"');
        out.extend_from_slice(value.as_bytes());
        out.push(b'"');
    } else {
        let mut text = String::new();
        json::push_string(&mut text, value);
        out.extend_from_slice(text.as_bytes());
    }
}

/// `B(f, x)` of a borrowed value.
pub(crate) fn framed_ref(format: &str, value: Ref<'_>) -> ProtocolResult<Vec<u8>> {
    Ref::Array(vec![Ref::String(format), value]).encode()
}

/// `B(f, x) = UTF8(json(canonical([f, x])))`.
pub(crate) fn framed(format: &str, value: Value) -> ProtocolResult<Vec<u8>> {
    Value::Array(vec![Value::string(format), value]).encode()
}

/// Parses text that must be the canonical encoding of what it parses to.
pub(crate) fn parse_canonical(bytes: &[u8]) -> ProtocolResult<Value> {
    parse_canonical_with(bytes, false)
}

/// Parses canonical lists of arrays, strings and unsigned integers.
pub(super) fn parse_canonical_list(bytes: &[u8]) -> ProtocolResult<Value> {
    parse_canonical_with(bytes, true)
}

fn parse_canonical_with(bytes: &[u8], list_only: bool) -> ProtocolResult<Value> {
    fn sorted(value: &Value) -> bool {
        match value {
            Value::Array(items) => items.iter().all(sorted),
            Value::Object(fields) => {
                fields
                    .windows(2)
                    .all(|pair| json::utf16_cmp(&pair[0].0, &pair[1].0).is_lt())
                    && fields.iter().all(|(_, value)| sorted(value))
            }
            _ => true,
        }
    }
    let value = parse(bytes, list_only)?;
    if (!list_only && !sorted(&value)) || value.encode()? != bytes {
        return invalid("non-canonical JSON");
    }
    Ok(value)
}

fn parse(bytes: &[u8], list_only: bool) -> ProtocolResult<Value> {
    let mut parser = Parser {
        bytes,
        at: 0,
        lenient: false,
        list_only,
    };
    let value = parser.value(0)?;
    if parser.at != bytes.len() {
        return invalid("trailing bytes after JSON");
    }
    Ok(value)
}

/// One field of an object parsed by [`parse_object_parts`]: its name, its
/// value if it was built, and the exact bytes the value was parsed from.
pub(crate) type ObjectPart<'a> = (String, Option<Value>, &'a [u8]);

/// How [`parse_object_parts`] parses one field's value.
pub(crate) enum Part {
    /// Builds the value.
    Build,
    /// Checks the value's grammar without building it; refused alike.
    Scan,
    /// The caller has read the value: the next `n` bytes are its canonical
    /// encoding, which the grammar accepts as exactly one value.
    Read(usize),
}

/// Parses a JSON object of the store's shapes, whitespace allowed, into its
/// fields, each with the exact bytes its value was parsed from, so that a
/// caller can check each part's canonical form on its own. `part` is given
/// each field's name and the bytes from its value on, and says how to parse
/// it.
pub(crate) fn parse_object_parts<'a>(
    bytes: &'a [u8],
    mut part: impl FnMut(&str, &'a [u8]) -> Part,
) -> ProtocolResult<Vec<ObjectPart<'a>>> {
    let mut parser = Parser {
        bytes,
        at: 0,
        lenient: true,
        list_only: false,
    };
    parser.skip_whitespace();
    parser.expect(b'{')?;
    let mut fields: Vec<ObjectPart<'a>> = Vec::new();
    if parser.token() != Some(b'}') {
        loop {
            let name = parser.string()?;
            parser.expect(b':')?;
            parser.skip_whitespace();
            let (value, raw) = match part(&name, &bytes[parser.at..]) {
                Part::Build => {
                    let (value, raw) = parser.part::<Value>(1)?;
                    (Some(value), raw)
                }
                Part::Scan => (None, parser.part::<()>(1)?.1),
                Part::Read(length) => {
                    let start = parser.at;
                    parser.at += length;
                    (None, &bytes[start..parser.at])
                }
            };
            if fields.iter().any(|(field, _, _)| *field == name) {
                return invalid("repeated JSON field");
            }
            fields.push((name, value, raw));
            match parser.token() {
                Some(b',') => parser.at += 1,
                Some(b'}') => break,
                _ => return invalid("malformed JSON object"),
            }
        }
    }
    parser.expect(b'}')?;
    if parser.at != bytes.len() {
        return invalid("trailing bytes after JSON");
    }
    Ok(fields)
}

/// Parses a JSON array of the store's shapes, whitespace allowed, into the
/// exact bytes of each item, without building the items.
pub(crate) fn parse_array_parts(bytes: &[u8]) -> ProtocolResult<Vec<&[u8]>> {
    let mut parser = Parser {
        bytes,
        at: 0,
        lenient: true,
        list_only: false,
    };
    parser.skip_whitespace();
    parser.expect(b'[')?;
    let mut items = Vec::new();
    if parser.token() != Some(b']') {
        loop {
            items.push(parser.part::<()>(1)?.1);
            match parser.token() {
                Some(b',') => parser.at += 1,
                Some(b']') => break,
                _ => return invalid("malformed JSON array"),
            }
        }
    }
    parser.expect(b']')?;
    if parser.at != bytes.len() {
        return invalid("trailing bytes after JSON");
    }
    Ok(items)
}

/// Reads a record's JSON straight into the caller's types, field by field,
/// with no whitespace. It does not check canonical form: a decoder that
/// uses it encodes what it read and refuses input that differs.
pub(crate) struct Reader<'a>(Parser<'a>);

impl<'a> Reader<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self(Parser {
            bytes,
            at: 0,
            lenient: false,
            list_only: false,
        })
    }

    /// An object: `field` is called with each name, and reads its value.
    pub(crate) fn object(
        &mut self,
        mut field: impl FnMut(&str, &mut Self) -> ProtocolResult<()>,
    ) -> ProtocolResult<()> {
        self.0.expect(b'{')?;
        if self.0.peek() == Some(b'}') {
            self.0.at += 1;
            return Ok(());
        }
        loop {
            let name = self.0.string()?;
            self.0.expect(b':')?;
            field(&name, self)?;
            match self.0.peek() {
                Some(b',') => self.0.at += 1,
                Some(b'}') => {
                    self.0.at += 1;
                    return Ok(());
                }
                _ => return invalid("malformed JSON object"),
            }
        }
    }

    /// An array: `item` reads each item.
    pub(crate) fn array(
        &mut self,
        mut item: impl FnMut(&mut Self) -> ProtocolResult<()>,
    ) -> ProtocolResult<()> {
        self.0.expect(b'[')?;
        if self.0.peek() == Some(b']') {
            self.0.at += 1;
            return Ok(());
        }
        loop {
            item(self)?;
            match self.0.peek() {
                Some(b',') => self.0.at += 1,
                Some(b']') => {
                    self.0.at += 1;
                    return Ok(());
                }
                _ => return invalid("malformed JSON array"),
            }
        }
    }

    pub(crate) fn string(&mut self) -> ProtocolResult<String> {
        self.0.string()
    }

    pub(crate) fn number(&mut self) -> ProtocolResult<u64> {
        match self.0.peek() {
            Some(b'0'..=b'9') => self.0.number(),
            _ => invalid("expected a number"),
        }
    }

    /// A byte string: an array of numbers 0–255.
    pub(crate) fn bytes(&mut self) -> ProtocolResult<Vec<u8>> {
        self.0.expect(b'[')?;
        let mut bytes = Vec::new();
        if self.0.peek() == Some(b']') {
            self.0.at += 1;
            return Ok(bytes);
        }
        let input = self.0.bytes;
        loop {
            // An item of one to three digits up to 255, then `,` or `]`:
            // read in one step, as the general path below reads it.
            let start = self.0.at;
            let mut end = start;
            let mut value = 0u32;
            while end < start + 3
                && let Some(digit @ b'0'..=b'9') = input.get(end).copied()
            {
                value = value * 10 + u32::from(digit - b'0');
                end += 1;
            }
            if end > start
                && let Ok(byte) = u8::try_from(value)
                && let Some(separator @ (b',' | b']')) = input.get(end).copied()
            {
                bytes.push(byte);
                self.0.at = end + 1;
                if separator == b']' {
                    return Ok(bytes);
                }
                continue;
            }
            let byte = u8::try_from(self.number()?)
                .map_err(|_| ProtocolError::InvalidRecord("byte out of range"))?;
            bytes.push(byte);
            match self.0.peek() {
                Some(b',') => self.0.at += 1,
                Some(b']') => {
                    self.0.at += 1;
                    return Ok(bytes);
                }
                _ => return invalid("malformed JSON array"),
            }
        }
    }

    /// How many bytes were read.
    pub(crate) fn position(&self) -> usize {
        self.0.at
    }
}

/// What [`Parser::walk`] builds from the values it reads.
trait Sink: Sized {
    fn bool(value: bool) -> Self;
    fn number(value: u64) -> Self;
    fn string(value: String) -> Self;
    fn array(items: Vec<Self>) -> Self;
    fn object(fields: Vec<(String, Self)>) -> Self;
}

impl Sink for Value {
    fn bool(value: bool) -> Self {
        Self::Bool(value)
    }
    fn number(value: u64) -> Self {
        Self::Number(value)
    }
    fn string(value: String) -> Self {
        Self::String(value)
    }
    fn array(items: Vec<Self>) -> Self {
        Self::Array(items)
    }
    fn object(fields: Vec<(String, Self)>) -> Self {
        Self::Object(fields)
    }
}

/// Builds nothing: a `Vec<()>` never allocates.
impl Sink for () {
    fn bool(_: bool) -> Self {}
    fn number(_: u64) -> Self {}
    fn string(_: String) -> Self {}
    fn array(_: Vec<Self>) -> Self {}
    fn object(_: Vec<(String, Self)>) -> Self {}
}

struct Parser<'a> {
    bytes: &'a [u8],
    at: usize,
    /// Whitespace between tokens is skipped rather than refused.
    lenient: bool,
    list_only: bool,
}

impl<'a> Parser<'a> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.at).copied()
    }

    /// The first byte of the next token, after any whitespace a lenient
    /// parser skips.
    fn token(&mut self) -> Option<u8> {
        self.skip_whitespace();
        self.peek()
    }

    fn skip_whitespace(&mut self) {
        if self.lenient {
            while matches!(self.bytes.get(self.at), Some(b' ' | b'\t' | b'\n' | b'\r')) {
                self.at += 1;
            }
        }
    }

    /// A value and the exact bytes it was parsed from.
    fn part<S: Sink>(&mut self, depth: usize) -> ProtocolResult<(S, &'a [u8])> {
        self.skip_whitespace();
        let start = self.at;
        let value = self.walk::<S>(depth)?;
        Ok((value, &self.bytes[start..self.at]))
    }

    fn expect(&mut self, byte: u8) -> ProtocolResult<()> {
        if self.token() == Some(byte) {
            self.at += 1;
            Ok(())
        } else {
            invalid("malformed JSON")
        }
    }

    fn literal(&mut self, text: &[u8]) -> ProtocolResult<()> {
        if self.bytes[self.at..].starts_with(text) {
            self.at += text.len();
            Ok(())
        } else {
            invalid("malformed JSON")
        }
    }

    fn value(&mut self, depth: usize) -> ProtocolResult<Value> {
        self.walk::<Value>(depth)
    }

    /// The grammar of a value, shared by [`Self::value`] and [`Self::scan`]:
    /// `S` builds what was read, or nothing.
    fn walk<S: Sink>(&mut self, depth: usize) -> ProtocolResult<S> {
        if depth > MAX_DEPTH {
            return invalid("JSON nested too deeply");
        }
        match self.token() {
            Some(b'"') => self.string().map(S::string),
            Some(b'[') if !self.list_only || depth < MAX_LIST_DEPTH => {
                self.at += 1;
                let mut items = Vec::new();
                if self.token() == Some(b']') {
                    self.at += 1;
                    return Ok(S::array(items));
                }
                loop {
                    items.push(self.walk::<S>(depth + 1)?);
                    match self.token() {
                        Some(b',') => self.at += 1,
                        Some(b']') => {
                            self.at += 1;
                            return Ok(S::array(items));
                        }
                        _ => return invalid("malformed JSON array"),
                    }
                }
            }
            Some(b'{') if !self.list_only => {
                self.at += 1;
                let mut fields: Vec<(String, S)> = Vec::new();
                if self.token() == Some(b'}') {
                    self.at += 1;
                    return Ok(S::object(fields));
                }
                loop {
                    let name = self.string()?;
                    self.expect(b':')?;
                    let value = self.walk::<S>(depth + 1)?;
                    if fields.iter().any(|(field, _)| *field == name) {
                        return invalid("repeated JSON field");
                    }
                    fields.push((name, value));
                    match self.token() {
                        Some(b',') => self.at += 1,
                        Some(b'}') => {
                            self.at += 1;
                            return Ok(S::object(fields));
                        }
                        _ => return invalid("malformed JSON object"),
                    }
                }
            }
            Some(b't') if !self.list_only => self.literal(b"true").map(|()| S::bool(true)),
            Some(b'f') if !self.list_only => self.literal(b"false").map(|()| S::bool(false)),
            Some(b'0'..=b'9') => self.number().map(S::number),
            _ => invalid("malformed JSON"),
        }
    }

    fn number(&mut self) -> ProtocolResult<u64> {
        // Digits as `u64::from_str` reads them: leading zeros allowed,
        // anything beyond `u64::MAX` refused.
        let mut value: Option<u64> = Some(0);
        while let Some(digit @ b'0'..=b'9') = self.peek() {
            value = value
                .and_then(|value| value.checked_mul(10))
                .and_then(|value| value.checked_add(u64::from(digit - b'0')));
            self.at += 1;
        }
        if matches!(self.peek(), Some(b'.' | b'e' | b'E')) {
            return invalid("not an integer");
        }
        match value {
            Some(value) if value <= MAX_SAFE_INTEGER => Ok(value),
            _ => invalid("number beyond the safe integer range"),
        }
    }

    fn hex4(&mut self) -> ProtocolResult<u32> {
        let digits = self
            .bytes
            .get(self.at..self.at + 4)
            .and_then(|digits| core::str::from_utf8(digits).ok())
            .and_then(|digits| u32::from_str_radix(digits, 16).ok())
            .ok_or(ProtocolError::InvalidRecord("malformed JSON escape"))?;
        self.at += 4;
        Ok(digits)
    }

    fn string(&mut self) -> ProtocolResult<String> {
        self.expect(b'"')?;
        let mut out = String::new();
        loop {
            let start = self.at;
            while !matches!(self.peek(), None | Some(b'"' | b'\\')) {
                if self.peek().is_some_and(|byte| byte < 0x20) {
                    return invalid("control character in JSON string");
                }
                self.at += 1;
            }
            out.push_str(
                core::str::from_utf8(&self.bytes[start..self.at])
                    .map_err(|_| ProtocolError::InvalidRecord("JSON string is not UTF-8"))?,
            );
            match self.peek() {
                Some(b'"') => {
                    self.at += 1;
                    return Ok(out);
                }
                Some(b'\\') => {
                    self.at += 1;
                    let escape = self
                        .peek()
                        .ok_or(ProtocolError::InvalidRecord("malformed JSON escape"))?;
                    self.at += 1;
                    match escape {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{8}'),
                        b'f' => out.push('\u{c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let unit = self.hex4()?;
                            let code = if (0xd800..0xdc00).contains(&unit) {
                                self.literal(b"\\u")?;
                                let low = self.hex4()?;
                                if !(0xdc00..0xe000).contains(&low) {
                                    return invalid("unpaired surrogate in JSON string");
                                }
                                0x10000 + ((unit - 0xd800) << 10) + (low - 0xdc00)
                            } else {
                                unit
                            };
                            out.push(char::from_u32(code).ok_or(ProtocolError::InvalidRecord(
                                "unpaired surrogate in JSON string",
                            ))?);
                        }
                        _ => return invalid("malformed JSON escape"),
                    }
                }
                _ => return invalid("unterminated JSON string"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Numbers are read as `u64::from_str` reads their digits.
    #[test]
    fn numbers_are_read_as_the_standard_library_reads_them() {
        let safe = MAX_SAFE_INTEGER.to_string();
        let unsafe_ = (MAX_SAFE_INTEGER + 1).to_string();
        let max = u64::MAX.to_string();
        let over = "18446744073709551616".to_owned();
        let long = "9".repeat(40);
        for digits in [
            "0",
            "7",
            "007",
            "255",
            "256",
            "00000000000000000000000001",
            &safe,
            &unsafe_,
            &max,
            &over,
            &long,
        ] {
            let expected = digits
                .parse::<u64>()
                .ok()
                .filter(|value| *value <= MAX_SAFE_INTEGER);
            assert_eq!(
                parse(digits.as_bytes(), false).ok(),
                expected.map(Value::Number)
            );
            let mut reader = Reader::new(digits.as_bytes());
            assert_eq!(reader.number().ok(), expected, "{digits}");
        }
        for text in ["1.0", "1e3", "-1", "", "a"] {
            assert!(parse(text.as_bytes(), false).is_err(), "{text}");
        }
    }

    /// A byte array's items are read as [`Reader::number`] reads them, and
    /// refused past 255: the short digits read on their own give the same.
    #[test]
    fn byte_items_are_read_as_numbers() {
        let long = "9".repeat(40);
        for item in [
            "0", "7", "07", "007", "0007", "99", "255", "256", "999", "1000", "0255", "00000255",
            &long, "1.0", "1e3", "12E1", "-1", "a", " 1",
        ] {
            let mut reader = Reader::new(item.as_bytes());
            let expected = reader
                .number()
                .ok()
                .filter(|_| reader.position() == item.len())
                .and_then(|value| u8::try_from(value).ok());
            for text in [format!("[{item}]"), format!("[1,{item},2]")] {
                let read = Reader::new(text.as_bytes()).bytes().ok();
                let wanted = expected.map(|byte| {
                    if text.starts_with("[1,") {
                        vec![1, byte, 2]
                    } else {
                        vec![byte]
                    }
                });
                assert_eq!(read, wanted, "{text}");
            }
        }
        let all: Vec<u8> = (0..=255).collect();
        let text = Value::bytes(&all).encode().unwrap();
        let mut reader = Reader::new(&text);
        assert_eq!(reader.bytes().unwrap(), all);
        assert_eq!(reader.position(), text.len());
    }

    /// A byte array reads as an array of [`Reader::number`] items, each
    /// refused past 255: the same arrays, the same outcome, the same end.
    #[test]
    fn byte_arrays_are_read_as_arrays_of_numbers() {
        fn reference(text: &[u8]) -> Option<(Vec<u8>, usize)> {
            let mut reader = Reader::new(text);
            let mut bytes = Vec::new();
            reader
                .array(|reader| {
                    let byte = u8::try_from(reader.number()?)
                        .map_err(|_| ProtocolError::InvalidRecord("byte out of range"))?;
                    bytes.push(byte);
                    Ok(())
                })
                .ok()?;
            Some((bytes, reader.position()))
        }
        let long = format!("[1,{},2]", "0".repeat(30));
        for text in [
            "[]",
            "[0]",
            "[255]",
            "[256]",
            "[1,2,3]",
            "[1,]",
            "[,1]",
            "[1 ,2]",
            "[ 1]",
            "[1, 2]",
            "[1,2",
            "[1",
            "[",
            "1,2]",
            "[1,2]x",
            "[1,2],[3]",
            "[256,1]",
            "[1,2,300]",
            "[0001,2]",
            "[007]",
            "[1000]",
            "[1.5]",
            "[01e1]",
            "[12E1,1]",
            "[-1]",
            "[1,-1]",
            "[a]",
            "[1;2]",
            "[1]]",
            "[99,999]",
            "[\"1\"]",
            &long,
        ] {
            let mut reader = Reader::new(text.as_bytes());
            let read = reader.bytes().ok().map(|bytes| (bytes, reader.position()));
            assert_eq!(read, reference(text.as_bytes()), "{text}");
        }
    }

    /// The borrowed encoder writes what the value encoder writes, for every
    /// byte and for strings that need escaping.
    #[test]
    fn a_borrowed_value_encodes_as_the_value() {
        let bytes: Vec<u8> = (0..=255).collect();
        let text = "\"\\\u{8}\u{c}\n\r\t\u{0}\u{1f}\u{7f} é \u{1F600}/";
        let value = Value::object(vec![
            ("b", Some(Value::bytes(&bytes))),
            ("a", Some(Value::string(text))),
            ("é", Some(Value::Number(MAX_SAFE_INTEGER))),
            (
                "e",
                Some(Value::Array(vec![Value::bytes(&[]), Value::string("")])),
            ),
            ("absent", None),
        ]);
        let borrowed = Ref::object(vec![
            ("b", Some(Ref::bytes(&bytes))),
            ("a", Some(Ref::string(text))),
            ("é", Some(Ref::Number(MAX_SAFE_INTEGER))),
            (
                "e",
                Some(Ref::Array(vec![Ref::bytes(&[]), Ref::string("")])),
            ),
            ("absent", None),
        ]);
        assert_eq!(borrowed.encode().unwrap(), value.encode().unwrap());
        assert!(Ref::Number(MAX_SAFE_INTEGER + 1).encode().is_err());
    }
}
