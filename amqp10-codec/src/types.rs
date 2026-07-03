//! AMQP 1.0 type system encoding/decoding.
//!
//! 对位: deps/amqp10_common (Erlang) + deps/rabbitmq_codegen/amqp-1.0/.
//! AMQP 1.0 §2.2 Type Encoding.

use bytes::BufMut;

/// Errors during AMQP 1.0 type decoding.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum DecodeError {
    #[error("unexpected end of data")]
    Eof,
    #[error("unknown type code: 0x{0:02x}")]
    UnknownCode(u8),
    #[error("invalid UTF-8")]
    BadUtf8,
}

/// An AMQP 1.0 value — the universal type for the type system.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Ubyte(u8),
    Ushort(u16),
    Uint(u32),
    Ulong(u64),
    Byte(i8),
    Short(i16),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    /// Binary data.
    Binary(Vec<u8>),
    /// UTF-8 string.
    Str(String),
    /// Symbolic string (interned, ASCII).
    Symbol(String),
    Timestamp(i64),
    /// Described value: (descriptor, value).
    Described(Box<Value>, Box<Value>),
    /// List of values.
    List(Vec<Value>),
    /// Key-value map (symbol keys).
    Map(Vec<(Value, Value)>),
}

impl Value {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Str(s) | Value::Symbol(s) => Some(s),
            _ => None,
        }
    }
    pub fn as_ulong(&self) -> Option<u64> {
        match self {
            Value::Ulong(n) => Some(*n),
            Value::Uint(n) => Some(*n as u64),
            Value::Ushort(n) => Some(*n as u64),
            Value::Ubyte(n) => Some(*n as u64),
            _ => None,
        }
    }
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(b) => Some(*b),
            _ => None,
        }
    }
    pub fn as_binary(&self) -> Option<&[u8]> {
        match self {
            Value::Binary(b) => Some(b),
            _ => None,
        }
    }
    pub fn as_list(&self) -> Option<&[Value]> {
        match self {
            Value::List(items) => Some(items),
            _ => None,
        }
    }
    pub fn as_described(&self) -> Option<(&Value, &Value)> {
        match self {
            Value::Described(desc, val) => Some((desc, val)),
            _ => None,
        }
    }
    pub fn as_map(&self) -> Option<&[(Value, Value)]> {
        match self {
            Value::Map(entries) => Some(entries),
            _ => None,
        }
    }
}

// ── Encoding ─────────────────────────────────────────────────────────────────

/// Encode a Value to a buffer using AMQP 1.0 type encoding.
pub fn encode(value: &Value, buf: &mut impl BufMut) {
    match value {
        Value::Null => buf.put_u8(0x40),
        Value::Bool(true) => buf.put_u8(0x41),
        Value::Bool(false) => buf.put_u8(0x42),
        Value::Ubyte(n) => { buf.put_u8(0x50); buf.put_u8(*n); }
        Value::Ushort(n) => { buf.put_u8(0x60); buf.put_u16(*n); }
        Value::Uint(n) => {
            if *n <= 255 { buf.put_u8(0x43); buf.put_u8(*n as u8); }
            else { buf.put_u8(0x70); buf.put_u32(*n); }
        }
        Value::Ulong(n) => {
            if *n == 0 { buf.put_u8(0x44); }
            else if *n <= 255 { buf.put_u8(0x53); buf.put_u8(*n as u8); }
            else { buf.put_u8(0x80); buf.put_u64(*n); }
        }
        Value::Byte(n) => { buf.put_u8(0x51); buf.put_i8(*n); }
        Value::Short(n) => { buf.put_u8(0x61); buf.put_i16(*n); }
        Value::Int(n) => { buf.put_u8(0x71); buf.put_i32(*n); }
        Value::Long(n) => { buf.put_u8(0x81); buf.put_i64(*n); }
        Value::Float(f) => { buf.put_u8(0x72); buf.put_f32(*f); }
        Value::Double(f) => { buf.put_u8(0x82); buf.put_f64(*f); }
        Value::Timestamp(t) => { buf.put_u8(0x83); buf.put_i64(*t); }
        Value::Binary(b) => encode_bytes(0xa0, 0xb0, b, buf),
        Value::Str(s) => encode_bytes(0xa1, 0xb1, s.as_bytes(), buf),
        Value::Symbol(s) => encode_bytes(0xa3, 0xb3, s.as_bytes(), buf),
        Value::Described(descriptor, value) => {
            buf.put_u8(0x00); // constructor prefix
            encode(descriptor, buf);
            encode(value, buf);
        }
        Value::List(items) => {
            let count = items.len();
            if count == 0 {
                buf.put_u8(0x45); // list0
            } else if count <= 255 {
                // list8: 0xc0 + size:1 + count:1 + items
                // size = count_byte(1) + items_bytes
                let mut tmp = Vec::new();
                for item in items { encode(item, &mut tmp); }
                buf.put_u8(0xc0);
                buf.put_u8((tmp.len() + 1) as u8); // +1 for count byte
                buf.put_u8(count as u8);
                buf.put_slice(&tmp);
            } else {
                // list32: 0xd0 + size:4 + count:4 + items
                let mut tmp = Vec::new();
                for item in items { encode(item, &mut tmp); }
                buf.put_u8(0xd0);
                buf.put_u32((tmp.len() + 4) as u32); // +4 for count bytes
                buf.put_u32(count as u32);
                buf.put_slice(&tmp);
            }
        }
        Value::Map(entries) => {
            let count = entries.len() * 2; // keys + values
            let mut tmp = Vec::new();
            for (k, v) in entries { encode(k, &mut tmp); encode(v, &mut tmp); }
            if tmp.len() <= 255 && count <= 255 {
                buf.put_u8(0xc1); buf.put_u8((tmp.len() + 1) as u8); buf.put_u8(count as u8);
            } else {
                buf.put_u8(0xd1); buf.put_u32((tmp.len() + 4) as u32); buf.put_u32(count as u32);
            }
            buf.put_slice(&tmp);
        }
    }
}

fn encode_bytes(small_code: u8, large_code: u8, data: &[u8], buf: &mut impl BufMut) {
    if data.len() <= 255 {
        buf.put_u8(small_code);
        buf.put_u8(data.len() as u8);
        buf.put_slice(data);
    } else {
        buf.put_u8(large_code);
        buf.put_u32(data.len() as u32);
        buf.put_slice(data);
    }
}

// ── Decoding ─────────────────────────────────────────────────────────────────

/// Decode a single AMQP 1.0 value from `buf`. Advances the cursor.
pub fn decode(buf: &mut &[u8]) -> Result<Value, DecodeError> {
    if buf.is_empty() { return Err(DecodeError::Eof); }
    let code = buf[0];
    *buf = &buf[1..];

    Ok(match code {
        0x40 => Value::Null,
        0x41 => Value::Bool(true),
        0x42 => Value::Bool(false),
        0x43 => Value::Uint(read_u8(buf)? as u32),  // uint small
        0x44 => Value::Ulong(0),                       // ulong zero
        0x45 => Value::List(Vec::new()),               // list0
        0x50 => Value::Ubyte(read_u8(buf)?),
        0x51 => Value::Byte(read_i8(buf)?),
        0x53 => Value::Ulong(read_u8(buf)? as u64),   // ulong small
        0x56 => Value::Bool(read_u8(buf)? != 0),       // bool (deprecated)
        0x60 => Value::Ushort(read_u16(buf)?),
        0x61 => Value::Short(read_i16(buf)?),
        0x70 => Value::Uint(read_u32(buf)?),
        0x71 => Value::Int(read_i32(buf)?),
        0x72 => Value::Float(read_f32(buf)?),
        0x80 => Value::Ulong(read_u64(buf)?),
        0x81 => Value::Long(read_i64(buf)?),
        0x82 => Value::Double(read_f64(buf)?),
        0x83 => Value::Timestamp(read_i64(buf)?),
        0x98 => Value::Byte(read_i8(buf)?),  // deprecated byte
        0xa0 => Value::Binary(read_vbin8(buf)?),
        0xa1 => Value::Str(read_str8(buf)?),
        0xa3 => Value::Symbol(read_str8(buf)?),
        0xb0 => Value::Binary(read_vbin32(buf)?),
        0xb1 => Value::Str(read_str32(buf)?),
        0xb3 => Value::Symbol(read_str32(buf)?),
        0xc0 => decode_list8(buf)?,
        0xd0 => decode_list32(buf)?,
        0xc1 => decode_map8(buf)?,
        0xd1 => decode_map32(buf)?,
        0x00 => {
            // Described value: descriptor + value
            let descriptor = decode(buf)?;
            let value = decode(buf)?;
            Value::Described(Box::new(descriptor), Box::new(value))
        }
        other => return Err(DecodeError::UnknownCode(other)),
    })
}

fn decode_list8(buf: &mut &[u8]) -> Result<Value, DecodeError> {
    let size = read_u8(buf)? as usize;
    let count = read_u8(buf)? as usize;
    let mut data = take(buf, size - 1)?;
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        if data.is_empty() { break; }
        items.push(decode(&mut data)?);
    }
    Ok(Value::List(items))
}

fn decode_list32(buf: &mut &[u8]) -> Result<Value, DecodeError> {
    let size = read_u32(buf)? as usize;
    let count = read_u32(buf)? as usize;
    let mut data = take(buf, size - 4)?;
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        if data.is_empty() { break; }
        items.push(decode(&mut data)?);
    }
    Ok(Value::List(items))
}

fn decode_map8(buf: &mut &[u8]) -> Result<Value, DecodeError> {
    let size = read_u8(buf)? as usize;
    let count = read_u8(buf)? as usize;
    let mut data = take(buf, size - 1)?;
    let mut entries = Vec::with_capacity(count / 2);
    let n = (count / 2).min(count); // pairs
    for _ in 0..n {
        if data.is_empty() { break; }
        let k = decode(&mut data)?;
        if data.is_empty() { break; }
        let v = decode(&mut data)?;
        entries.push((k, v));
    }
    Ok(Value::Map(entries))
}

fn decode_map32(buf: &mut &[u8]) -> Result<Value, DecodeError> {
    let size = read_u32(buf)? as usize;
    let count = read_u32(buf)? as usize;
    let mut data = take(buf, size - 4)?;
    let mut entries = Vec::with_capacity(count / 2);
    let n = count / 2;
    for _ in 0..n {
        if data.is_empty() { break; }
        let k = decode(&mut data)?;
        if data.is_empty() { break; }
        let v = decode(&mut data)?;
        entries.push((k, v));
    }
    Ok(Value::Map(entries))
}

// ── Low-level readers ────────────────────────────────────────────────────────

fn read_u8(buf: &mut &[u8]) -> Result<u8, DecodeError> {
    if buf.is_empty() { return Err(DecodeError::Eof); }
    let v = buf[0];
    *buf = &buf[1..];
    Ok(v)
}
fn read_i8(buf: &mut &[u8]) -> Result<i8, DecodeError> {
    Ok(read_u8(buf)? as i8)
}
fn read_u16(buf: &mut &[u8]) -> Result<u16, DecodeError> {
    if buf.len() < 2 { return Err(DecodeError::Eof); }
    let v = u16::from_be_bytes([buf[0], buf[1]]);
    *buf = &buf[2..];
    Ok(v)
}
fn read_i16(buf: &mut &[u8]) -> Result<i16, DecodeError> {
    Ok(read_u16(buf)? as i16)
}
fn read_u32(buf: &mut &[u8]) -> Result<u32, DecodeError> {
    if buf.len() < 4 { return Err(DecodeError::Eof); }
    let v = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    *buf = &buf[4..];
    Ok(v)
}
fn read_i32(buf: &mut &[u8]) -> Result<i32, DecodeError> {
    Ok(read_u32(buf)? as i32)
}
fn read_f32(buf: &mut &[u8]) -> Result<f32, DecodeError> {
    Ok(f32::from_bits(read_u32(buf)?))
}
fn read_u64(buf: &mut &[u8]) -> Result<u64, DecodeError> {
    if buf.len() < 8 { return Err(DecodeError::Eof); }
    let bytes: [u8; 8] = buf[..8].try_into().unwrap();
    *buf = &buf[8..];
    Ok(u64::from_be_bytes(bytes))
}
fn read_i64(buf: &mut &[u8]) -> Result<i64, DecodeError> {
    Ok(read_u64(buf)? as i64)
}
fn read_f64(buf: &mut &[u8]) -> Result<f64, DecodeError> {
    Ok(f64::from_bits(read_u64(buf)?))
}
fn read_vbin8(buf: &mut &[u8]) -> Result<Vec<u8>, DecodeError> {
    let len = read_u8(buf)? as usize;
    Ok(take(buf, len)?.to_vec())
}
fn read_str8(buf: &mut &[u8]) -> Result<String, DecodeError> {
    let data = read_vbin8(buf)?;
    String::from_utf8(data).map_err(|_| DecodeError::BadUtf8)
}
fn read_vbin32(buf: &mut &[u8]) -> Result<Vec<u8>, DecodeError> {
    let len = read_u32(buf)? as usize;
    Ok(take(buf, len)?.to_vec())
}
fn read_str32(buf: &mut &[u8]) -> Result<String, DecodeError> {
    let data = read_vbin32(buf)?;
    String::from_utf8(data).map_err(|_| DecodeError::BadUtf8)
}
fn take<'a>(buf: &mut &'a [u8], n: usize) -> Result<&'a [u8], DecodeError> {
    if buf.len() < n { return Err(DecodeError::Eof); }
    let (head, tail) = buf.split_at(n);
    *buf = tail;
    Ok(head)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(v: Value) {
        let mut buf = Vec::new();
        encode(&v, &mut buf);
        let mut cursor = &buf[..];
        let decoded = decode(&mut cursor).unwrap();
        assert_eq!(decoded, v);
        assert!(cursor.is_empty(), "trailing bytes");
    }

    #[test] fn rt_null() { roundtrip(Value::Null); }
    #[test] fn rt_bool() { roundtrip(Value::Bool(true)); roundtrip(Value::Bool(false)); }
    #[test] fn rt_ubyte() { roundtrip(Value::Ubyte(42)); }
    #[test] fn rt_uint_small() { roundtrip(Value::Uint(100)); }
    #[test] fn rt_uint_large() { roundtrip(Value::Uint(0x12345678)); }
    #[test] fn rt_ulong_zero() { roundtrip(Value::Ulong(0)); }
    #[test] fn rt_ulong_small() { roundtrip(Value::Ulong(42)); }
    #[test] fn rt_ulong_large() { roundtrip(Value::Ulong(0x123456789ABCDEF0)); }
    #[test] fn rt_long() { roundtrip(Value::Long(-12345)); }
    #[test] fn rt_float() { roundtrip(Value::Float(3.146)); }
    #[test] fn rt_double() { roundtrip(Value::Double(2.71851)); }
    #[test] fn rt_str() { roundtrip(Value::Str("hello world".into())); }
    #[test] fn rt_str_empty() { roundtrip(Value::Str("".into())); }
    #[test] fn rt_str_large() { roundtrip(Value::Str("x".repeat(300))); }
    #[test] fn rt_symbol() { roundtrip(Value::Symbol("amqp:open".into())); }
    #[test] fn rt_binary() { roundtrip(Value::Binary(b"data".to_vec())); }
    #[test] fn rt_binary_empty() { roundtrip(Value::Binary(vec![])); }
    #[test] fn rt_list_empty() { roundtrip(Value::List(vec![])); }
    #[test] fn rt_list_small() {
        roundtrip(Value::List(vec![Value::Ulong(1), Value::Str("a".into())]));
    }
    #[test] fn rt_map() {
        roundtrip(Value::Map(vec![
            (Value::Symbol("k".into()), Value::Str("v".into())),
            (Value::Symbol("n".into()), Value::Uint(42)),
        ]));
    }
    #[test] fn rt_described() {
        roundtrip(Value::Described(
            Box::new(Value::Ulong(0x10)),
            Box::new(Value::List(vec![Value::Str("container-id".into())])),
        ));
    }
    #[test] fn rt_timestamp() { roundtrip(Value::Timestamp(1700000000)); }
}
