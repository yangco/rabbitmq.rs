//! AMQP 1.0 performatives.
//!
//! 对位: deps/amqp10_common/include/amqp10_types.hrl + deps/rabbit/src/rabbit_amqp_session.erl.
//! AMQP 1.0 §2.4 Connection + §2.5 Session + §2.6 Link.

use crate::types::{encode, DecodeError, Value};

/// Descriptor codes for AMQP 1.0 performatives (AMQP 1.0 §2.4-2.7).
pub mod desc {
    // Connection
    pub const OPEN: u64 = 0x10;
    pub const BEGIN: u64 = 0x11;
    pub const PIPELINE: u64 = 0x12;
    pub const CLOSE: u64 = 0x18;
    pub const END: u64 = 0x17;
    // Session
    // (begin/end are on connection channel)
    // Link
    pub const ATTACH: u64 = 0x12; // Note: same code used in different contexts
    pub const FLOW: u64 = 0x13;
    pub const TRANSFER: u64 = 0x14;
    pub const DISPOSITION: u64 = 0x15;
    pub const DETACH: u64 = 0x16;
    // SASL
    pub const SASL_MECHANISMS: u64 = 0x40;
    pub const SASL_INIT: u64 = 0x41;
    pub const SASL_CHALLENGE: u64 = 0x42;
    pub const SASL_RESPONSE: u64 = 0x43;
    pub const SASL_OUTCOME: u64 = 0x44;
}

/// Performative types decoded from a frame body.
#[derive(Debug, Clone, PartialEq)]
pub enum Performative {
    Open(Open),
    Close(Close),
    Begin(Begin),
    End(End),
    Attach(Attach),
    Detach(Detach),
    Transfer(Transfer),
    Flow(Flow),
    Disposition(Disposition),
    /// Unknown performative with raw descriptor.
    Unknown(u64, Vec<Value>),
    /// SASL performatives.
    SaslMechanisms(Vec<String>),
    SaslInit { mechanism: String, initial_response: Vec<u8>, hostname: Option<String> },
    SaslOutcome { code: u8, additional_data: Option<Vec<u8>> },
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Open {
    pub container_id: String,
    pub hostname: Option<String>,
    pub max_frame_size: Option<u32>,
    pub channel_max: Option<u16>,
    pub idle_timeout: Option<u32>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Close {
    pub error: Option<Value>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Begin {
    pub remote_channel: Option<u16>,
    pub next_outgoing_id: u32,
    pub incoming_window: u32,
    pub outgoing_window: u32,
    pub handle_max: Option<u32>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct End {
    pub error: Option<Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Attach {
    pub name: String,
    pub handle: u32,
    pub role: Role,
    pub snd_settle_mode: Option<u8>,
    pub rcv_settle_mode: Option<u8>,
    pub target: Option<Value>,
    pub source: Option<Value>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Role { Sender, Receiver }

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Detach {
    pub handle: u32,
    pub closed: bool,
    pub error: Option<Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Transfer {
    pub handle: u32,
    pub delivery_id: Option<u32>,
    pub delivery_tag: Option<Vec<u8>>,
    pub message_format: Option<u32>,
    pub settled: Option<bool>,
    pub more: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Flow {
    pub next_incoming_id: Option<u32>,
    pub incoming_window: u32,
    pub next_outgoing_id: u32,
    pub outgoing_window: u32,
    pub handle: Option<u32>,
    pub link_credit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Disposition {
    pub role: Role,
    pub first: u32,
    pub last: Option<u32>,
    pub settled: bool,
    pub state: Option<Value>,
}

/// Decode a performative from a frame body's first Value.
pub fn decode_performative(value: &Value) -> Result<Performative, DecodeError> {
    let (descriptor, fields) = match value {
        Value::Described(d, v) => (d.as_ulong(), (**v).clone()),
        _ => return Err(DecodeError::UnknownCode(0)),
    };
    let descriptor = descriptor.ok_or(DecodeError::UnknownCode(0))?;
    let list: Vec<Value> = match &fields {
        Value::List(items) => items.clone(),
        _ => vec![fields],
    };

    Ok(match descriptor {
        desc::OPEN => Performative::Open(Open {
            container_id: list.first().and_then(|v| v.as_str().map(String::from)).unwrap_or_default(),
            hostname: list.get(1).and_then(|v| v.as_str().map(String::from)),
            max_frame_size: list.get(2).and_then(|v| v.as_ulong()).map(|v| v as u32),
            channel_max: list.get(3).and_then(|v| v.as_ulong()).map(|v| v as u16),
            idle_timeout: list.get(4).and_then(|v| v.as_ulong()).map(|v| v as u32),
        }),
        desc::CLOSE => Performative::Close(Close {
            error: list.first().cloned(),
        }),
        desc::BEGIN => Performative::Begin(Begin {
            remote_channel: list.first().and_then(|v| v.as_ulong()).map(|v| v as u16),
            next_outgoing_id: list.get(1).and_then(|v| v.as_ulong()).unwrap_or(0) as u32,
            incoming_window: list.get(2).and_then(|v| v.as_ulong()).unwrap_or(65535) as u32,
            outgoing_window: list.get(3).and_then(|v| v.as_ulong()).unwrap_or(65536) as u32,
            handle_max: list.get(4).and_then(|v| v.as_ulong()).map(|v| v as u32),
        }),
        desc::END => Performative::End(End { error: list.first().cloned() }),
        desc::ATTACH => Performative::Attach(Attach {
            name: list.first().and_then(|v| v.as_str().map(String::from)).unwrap_or_default(),
            handle: list.get(1).and_then(|v| v.as_ulong()).unwrap_or(0) as u32,
            role: if list.get(2).and_then(|v| v.as_bool()).unwrap_or(false) { Role::Receiver } else { Role::Sender },
            snd_settle_mode: list.get(3).and_then(|v| v.as_ulong()).map(|v| v as u8),
            rcv_settle_mode: list.get(4).and_then(|v| v.as_ulong()).map(|v| v as u8),
            source: list.get(5).cloned(),
            target: list.get(6).cloned(),
        }),
        desc::DETACH => Performative::Detach(Detach {
            handle: list.first().and_then(|v| v.as_ulong()).unwrap_or(0) as u32,
            closed: list.get(1).and_then(|v| v.as_bool()).unwrap_or(false),
            error: list.get(2).cloned(),
        }),
        desc::TRANSFER => Performative::Transfer(Transfer {
            handle: list.first().and_then(|v| v.as_ulong()).unwrap_or(0) as u32,
            delivery_id: list.get(1).and_then(|v| v.as_ulong()).map(|v| v as u32),
            delivery_tag: list.get(2).and_then(|v| v.as_binary().map(|b| b.to_vec())),
            message_format: list.get(3).and_then(|v| v.as_ulong()).map(|v| v as u32),
            settled: list.get(4).and_then(|v| v.as_bool()),
            more: list.get(5).and_then(|v| v.as_bool()).unwrap_or(false),
        }),
        desc::FLOW => Performative::Flow(Flow {
            next_incoming_id: list.first().and_then(|v| v.as_ulong()).map(|v| v as u32),
            incoming_window: list.get(1).and_then(|v| v.as_ulong()).unwrap_or(0) as u32,
            next_outgoing_id: list.get(2).and_then(|v| v.as_ulong()).unwrap_or(0) as u32,
            outgoing_window: list.get(3).and_then(|v| v.as_ulong()).unwrap_or(0) as u32,
            handle: list.get(4).and_then(|v| v.as_ulong()).map(|v| v as u32),
            link_credit: list.get(5).and_then(|v| v.as_ulong()).map(|v| v as u32),
        }),
        desc::DISPOSITION => Performative::Disposition(Disposition {
            role: if list.first().and_then(|v| v.as_bool()).unwrap_or(false) { Role::Receiver } else { Role::Sender },
            first: list.get(1).and_then(|v| v.as_ulong()).unwrap_or(0) as u32,
            last: list.get(2).and_then(|v| v.as_ulong()).map(|v| v as u32),
            settled: list.get(3).and_then(|v| v.as_bool()).unwrap_or(true),
            state: list.get(4).cloned(),
        }),
        desc::SASL_MECHANISMS => {
            let mechs = list.first().and_then(|v| match v {
                Value::Symbol(s) => Some(s.split(' ').map(String::from).collect()),
                Value::Str(s) => Some(s.split(' ').map(String::from).collect()),
                _ => None,
            }).unwrap_or_default();
            Performative::SaslMechanisms(mechs)
        }
        desc::SASL_INIT => Performative::SaslInit {
            mechanism: list.first().and_then(|v| v.as_str().map(String::from)).unwrap_or_default(),
            initial_response: list.get(1).and_then(|v| v.as_binary().map(|b| b.to_vec())).unwrap_or_default(),
            hostname: list.get(2).and_then(|v| v.as_str().map(String::from)),
        },
        desc::SASL_OUTCOME => Performative::SaslOutcome {
            code: list.first().and_then(|v| v.as_ulong()).unwrap_or(0) as u8,
            additional_data: list.get(1).and_then(|v| v.as_binary().map(|b| b.to_vec())),
        },
        other => Performative::Unknown(other, list),
    })
}

/// Encode a performative as an AMQP described value.
pub fn encode_performative(descriptor: u64, fields: &[Value], buf: &mut Vec<u8>) {
    let value = Value::Described(
        Box::new(Value::Ulong(descriptor)),
        Box::new(Value::List(fields.to_vec())),
    );
    encode(&value, buf);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_roundtrip() {
        let open_val = Value::Described(
            Box::new(Value::Ulong(desc::OPEN)),
            Box::new(Value::List(vec![
                Value::Str("my-container".into()),
                Value::Str("localhost".into()),
                Value::Uint(65536),
                Value::Uint(1000),
            ])),
        );
        let perf = decode_performative(&open_val).unwrap();
        match perf {
            Performative::Open(o) => {
                assert_eq!(o.container_id, "my-container");
                assert_eq!(o.hostname.as_deref(), Some("localhost"));
                assert_eq!(o.max_frame_size, Some(65536));
            }
            _ => panic!("expected Open"),
        }
    }

    #[test]
    fn attach_sender() {
        let attach_val = Value::Described(
            Box::new(Value::Ulong(desc::ATTACH)),
            Box::new(Value::List(vec![
                Value::Str("link1".into()),
                Value::Uint(0),     // handle
                Value::Bool(false), // role=false=sender
            ])),
        );
        let perf = decode_performative(&attach_val).unwrap();
        match perf {
            Performative::Attach(a) => {
                assert_eq!(a.name, "link1");
                assert_eq!(a.handle, 0);
                assert_eq!(a.role, Role::Sender);
            }
            _ => panic!("expected Attach"),
        }
    }

    #[test]
    fn transfer_roundtrip() {
        let transfer_val = Value::Described(
            Box::new(Value::Ulong(desc::TRANSFER)),
            Box::new(Value::List(vec![
                Value::Uint(0),              // handle
                Value::Uint(1),              // delivery-id
                Value::Binary(b"tag1".to_vec()), // delivery-tag
                Value::Uint(0),              // message-format
            ])),
        );
        let perf = decode_performative(&transfer_val).unwrap();
        match perf {
            Performative::Transfer(t) => {
                assert_eq!(t.handle, 0);
                assert_eq!(t.delivery_id, Some(1));
                assert_eq!(t.delivery_tag.as_deref(), Some(b"tag1".as_slice()));
            }
            _ => panic!("expected Transfer"),
        }
    }

    #[test]
    fn sasl_init() {
        let sasl_val = Value::Described(
            Box::new(Value::Ulong(desc::SASL_INIT)),
            Box::new(Value::List(vec![
                Value::Symbol("PLAIN".into()),
                Value::Binary(b"\0guest\0guest".to_vec()),
            ])),
        );
        let perf = decode_performative(&sasl_val).unwrap();
        match perf {
            Performative::SaslInit { mechanism, initial_response, .. } => {
                assert_eq!(mechanism, "PLAIN");
                assert_eq!(initial_response, b"\0guest\0guest");
            }
            _ => panic!("expected SaslInit"),
        }
    }
}
