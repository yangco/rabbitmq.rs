//! AMQP 0-9-1 domain type encode/decode.
//!
//! 对位: deps/rabbitmq_codegen 生成的 rabbit_framing 中字段编解码 +
//! deps/rabbit 的 rabbit_binary_generator.erl / rabbit_binary_parser.erl.
//!
//! Big-endian, network order throughout. `bit` arguments are *not* handled here
//! — they are packed by the generated per-method codec (see `generated.rs`),
//! because packing depends on the surrounding argument layout.

use bytes::{Buf, BufMut};

use crate::error::{DecodeError, DecodeResult};

// ---- integer / scalar base types (used by generated method codecs) ----------

/// Write an `octet` (u8).
pub fn write_octet(w: &mut impl BufMut, v: u8) {
    w.put_u8(v);
}

pub fn read_octet(r: &mut &[u8]) -> DecodeResult<u8> {
    if r.remaining() < 1 {
        return Err(DecodeError::UnexpectedEof);
    }
    Ok(r.get_u8())
}

/// Write a `short` (u16, big-endian).
pub fn write_short(w: &mut impl BufMut, v: u16) {
    w.put_u16(v);
}

pub fn read_short(r: &mut &[u8]) -> DecodeResult<u16> {
    if r.remaining() < 2 {
        return Err(DecodeError::UnexpectedEof);
    }
    Ok(r.get_u16())
}

/// Write a `long` (u32, big-endian).
pub fn write_long(w: &mut impl BufMut, v: u32) {
    w.put_u32(v);
}

pub fn read_long(r: &mut &[u8]) -> DecodeResult<u32> {
    if r.remaining() < 4 {
        return Err(DecodeError::UnexpectedEof);
    }
    Ok(r.get_u32())
}

/// Write a `longlong` / `timestamp` (u64, big-endian).
pub fn write_longlong(w: &mut impl BufMut, v: u64) {
    w.put_u64(v);
}

pub fn read_longlong(r: &mut &[u8]) -> DecodeResult<u64> {
    if r.remaining() < 8 {
        return Err(DecodeError::UnexpectedEof);
    }
    Ok(r.get_u64())
}

/// Write a `shortstr`: 1-byte length prefix + UTF-8 bytes.
pub fn write_shortstr(w: &mut impl BufMut, s: &str) {
    let b = s.as_bytes();
    // Length is u8; callers building malformed strings would panic here.
    // For broker-controlled paths this never exceeds 255.
    w.put_u8(b.len() as u8);
    w.put_slice(b);
}

pub fn read_shortstr(r: &mut &[u8]) -> DecodeResult<String> {
    let len = read_octet(r)? as usize;
    if r.remaining() < len {
        return Err(DecodeError::UnexpectedEof);
    }
    let bytes = r.copy_to_bytes(len);
    Ok(String::from_utf8(bytes.to_vec())?)
}

/// Write a `longstr`: 4-byte length prefix + raw bytes (opaque, may be non-UTF-8).
pub fn write_longstr(w: &mut impl BufMut, b: &[u8]) {
    w.put_u32(b.len() as u32);
    w.put_slice(b);
}

pub fn read_longstr(r: &mut &[u8]) -> DecodeResult<Vec<u8>> {
    let len = read_long(r)? as usize;
    if r.remaining() < len {
        return Err(DecodeError::UnexpectedEof);
    }
    Ok(r.copy_to_bytes(len).to_vec())
}

// ---- field tables ----------------------------------------------------------
//
// 对位: rabbit_binary_generator:generate_table / rabbit_binary_parser:parse_table.

/// An ordered collection of (key, value) pairs, matching AMQP table semantics.
/// Insertion order is preserved for faithful round-tripping.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FieldTable {
    pub entries: Vec<(String, FieldValue)>,
}

impl FieldTable {
    pub fn new() -> Self {
        Self { entries: Vec::new() }
    }
    pub fn push(&mut self, k: impl Into<String>, v: FieldValue) {
        self.entries.push((k.into(), v));
    }
    pub fn get(&self, k: &str) -> Option<&FieldValue> {
        self.entries
            .iter()
            .rev()
            .find(|(name, _)| name == k)
            .map(|(_, v)| v)
    }
}

/// A value that can appear in an AMQP field table.
///
/// Covers the common RabbitMQ field-value type codes; `Decimal` and `ByteArray`
/// are omitted from the MVP.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldValue {
    Bool(bool),          // 't'
    SignedByte(i8),      // 'b'
    UnsignedByte(u8),    // 'B'
    SignedShort(i16),    // 's'
    UnsignedShort(u16),  // 'u'
    SignedInt(i32),       // 'I'
    UnsignedInt(u32),     // 'i'
    SignedLong(i64),      // 'l'
    UnsignedLong(u64),    // 'L'
    Float(f32),           // 'f'
    Double(f64),          // 'd'
    LongString(Vec<u8>),  // 'S'
    Array(Vec<FieldValue>), // 'A'
    Timestamp(u64),       // 'T'
    Table(FieldTable),    // 'F'
    Void,                 // 'V'
}

/// Write a full field table, prefixed with its 4-byte length.
pub fn write_table(w: &mut impl BufMut, t: &FieldTable) {
    let mut body = bytes::BytesMut::new();
    for (k, v) in &t.entries {
        write_shortstr(&mut body, k);
        write_field_value(&mut body, v);
    }
    write_longstr(w, &body);
}

pub fn read_table(r: &mut &[u8]) -> DecodeResult<FieldTable> {
    let len = read_long(r)? as usize;
    if r.remaining() < len {
        return Err(DecodeError::UnexpectedEof);
    }
    let bytes = r.copy_to_bytes(len);
    let mut sub = &bytes[..];
    let mut entries = Vec::new();
    while sub.has_remaining() {
        let key = read_shortstr(&mut sub)?;
        let val = read_field_value(&mut sub)?;
        entries.push((key, val));
    }
    Ok(FieldTable { entries })
}

fn write_field_value(w: &mut impl BufMut, v: &FieldValue) {
    match v {
        FieldValue::Bool(b) => {
            w.put_u8(b't');
            write_octet(w, if *b { 1 } else { 0 });
        }
        FieldValue::SignedByte(x) => {
            w.put_u8(b'b');
            write_octet(w, *x as u8);
        }
        FieldValue::UnsignedByte(x) => {
            w.put_u8(b'B');
            write_octet(w, *x);
        }
        FieldValue::SignedShort(x) => {
            w.put_u8(b's');
            write_short(w, *x as u16);
        }
        FieldValue::UnsignedShort(x) => {
            w.put_u8(b'u');
            write_short(w, *x);
        }
        FieldValue::SignedInt(x) => {
            w.put_u8(b'I');
            write_long(w, *x as u32);
        }
        FieldValue::UnsignedInt(x) => {
            w.put_u8(b'i');
            write_long(w, *x);
        }
        FieldValue::SignedLong(x) => {
            w.put_u8(b'l');
            write_longlong(w, *x as u64);
        }
        FieldValue::UnsignedLong(x) => {
            w.put_u8(b'L');
            write_longlong(w, *x);
        }
        FieldValue::Float(x) => {
            w.put_u8(b'f');
            write_long(w, x.to_bits());
        }
        FieldValue::Double(x) => {
            w.put_u8(b'd');
            write_longlong(w, x.to_bits());
        }
        FieldValue::LongString(b) => {
            w.put_u8(b'S');
            write_longstr(w, b);
        }
        FieldValue::Array(items) => {
            w.put_u8(b'A');
            let mut body = bytes::BytesMut::new();
            for item in items {
                write_field_value(&mut body, item);
            }
            write_longstr(w, &body);
        }
        FieldValue::Timestamp(x) => {
            w.put_u8(b'T');
            write_longlong(w, *x);
        }
        FieldValue::Table(t) => {
            w.put_u8(b'F');
            write_table(w, t);
        }
        FieldValue::Void => {
            w.put_u8(b'V');
        }
    }
}

fn read_field_value(r: &mut &[u8]) -> DecodeResult<FieldValue> {
    let code = read_octet(r)?;
    Ok(match code {
        b't' => FieldValue::Bool(read_octet(r)? != 0),
        b'b' => FieldValue::SignedByte(read_octet(r)? as i8),
        b'B' => FieldValue::UnsignedByte(read_octet(r)?),
        b's' => FieldValue::SignedShort(read_short(r)? as i16),
        b'u' => FieldValue::UnsignedShort(read_short(r)?),
        b'I' => FieldValue::SignedInt(read_long(r)? as i32),
        b'i' => FieldValue::UnsignedInt(read_long(r)?),
        b'l' => FieldValue::SignedLong(read_longlong(r)? as i64),
        b'L' => FieldValue::UnsignedLong(read_longlong(r)?),
        b'f' => FieldValue::Float(f32::from_bits(read_long(r)?)),
        b'd' => FieldValue::Double(f64::from_bits(read_longlong(r)?)),
        b'S' => FieldValue::LongString(read_longstr(r)?),
        b'A' => {
            let len = read_long(r)? as usize;
            if r.remaining() < len {
                return Err(DecodeError::UnexpectedEof);
            }
            let bytes = r.copy_to_bytes(len);
            let mut sub = &bytes[..];
            let mut items = Vec::new();
            while sub.has_remaining() {
                items.push(read_field_value(&mut sub)?);
            }
            FieldValue::Array(items)
        }
        b'T' => FieldValue::Timestamp(read_longlong(r)?),
        b'F' => FieldValue::Table(read_table(r)?),
        b'V' => FieldValue::Void,
        other => return Err(DecodeError::UnknownFieldValueType(other)),
    })
}
