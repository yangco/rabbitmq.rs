//! AMQP 1.0 performatives.
//!
//! 对位: deps/amqp10_common/include/amqp10_types.hrl + deps/rabbit/src/rabbit_amqp_session.erl.
//! AMQP 1.0 §2.4 Connection + §2.5 Session + §2.6 Link.

use crate::types::{encode, DecodeError, Value};

/// Extract the selector-filter string + no-local flag from an Attach source
/// value. The source is `Described(0x28, List)`; field 7 is the filter map
/// (`Described(0x468C, Map)` of name → described filter). Recognizes
/// `apache.org:selector-filter:1.0` (0x468D, value=str) + `no-local`
/// (0x468E). AMQP 1.0 §3.5.3 / §3.4. 对位: rabbit_amqp1_0_filter.
pub fn extract_filter(source: &Value) -> (Option<String>, bool) {
    let (_, inner) = match source.as_described() {
        Some(d) => d,
        None => return (None, false),
    };
    let list = match inner.as_list() {
        Some(l) => l,
        None => return (None, false),
    };
    let filter_val = match list.get(7) {
        Some(v) => v,
        None => return (None, false),
    };
    let (_, filter_map) = match filter_val.as_described() {
        Some(d) => d,
        None => return (None, false),
    };
    let entries = match filter_map.as_map() {
        Some(m) => m,
        None => return (None, false),
    };
    let mut selector = None;
    let mut no_local = false;
    for (_name, v) in entries {
        if let Some((code, inner)) = v.as_described() {
            match code.as_ulong().unwrap_or(0) {
                c if c == desc::SELECTOR_FILTER => {
                    if let Value::Str(s) = inner {
                        selector = Some(s.clone());
                    }
                }
                c if c == desc::NO_LOCAL => no_local = true,
                _ => {}
            }
        }
    }
    (selector, no_local)
}

/// Descriptor codes for AMQP 1.0 performatives (AMQP 1.0 §2.4-2.7).
pub mod desc {
    // Connection
    pub const OPEN: u64 = 0x10;
    pub const BEGIN: u64 = 0x11;
    pub const CLOSE: u64 = 0x18;
    pub const END: u64 = 0x17;
    // Link
    pub const ATTACH: u64 = 0x12;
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
    // Delivery state (outcomes) — AMQP 1.0 §2.6.16-19
    pub const ACCEPTED: u64 = 0x24;
    pub const REJECTED: u64 = 0x25;
    pub const RELEASED: u64 = 0x26;
    pub const MODIFIED: u64 = 0x27;
    // Message sections — AMQP 1.0 §3.2.1.
    pub const HEADER: u64 = 0x70;
    pub const DELIVERY_ANNOTATIONS: u64 = 0x71;
    pub const MESSAGE_ANNOTATIONS: u64 = 0x72;
    pub const PROPERTIES: u64 = 0x73;
    pub const APPLICATION_PROPERTIES: u64 = 0x74;
    pub const DATA: u64 = 0x75;
    pub const AMQP_SEQUENCE: u64 = 0x76;
    pub const AMQP_VALUE: u64 = 0x77;
    pub const FOOTER: u64 = 0x78;
    // Source/Target map fields + filter codes — AMQP 1.0 §3.5.
    pub const FILTER: u64 = 0x0000_0468C;
    pub const SELECTOR_FILTER: u64 = 0x0000_0468D;
    pub const NO_LOCAL: u64 = 0x0000_0468E;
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

// ── Delivery state (outcomes) — AMQP 1.0 §2.6.16-19 ───────────────────────

/// Delivery outcome for Disposition. Used by the broker to tell the client
/// the final state of a delivery (Accepted/Rejected/Released/Modified).
#[derive(Debug, Clone, PartialEq)]
pub enum DeliveryState {
    Accepted,
    Rejected { error_description: Option<String> },
    Released,
    Modified { delivery_failed: bool, undeliverable_here: bool },
}

impl DeliveryState {
    /// Encode to an AMQP 1.0 described value.
    pub fn encode_value(&self) -> Value {
        match self {
            DeliveryState::Accepted => Value::Described(
                Box::new(Value::Ulong(desc::ACCEPTED)),
                Box::new(Value::List(vec![])),
            ),
            DeliveryState::Rejected { error_description } => {
                let fields = match error_description {
                    Some(desc) => vec![Value::Described(
                        Box::new(Value::Ulong(0x1d)), // error: symbol+description
                        Box::new(Value::List(vec![
                            Value::Symbol("amqp:internal-error".into()),
                            Value::Str(desc.clone()),
                        ])),
                    )],
                    None => vec![],
                };
                Value::Described(
                    Box::new(Value::Ulong(desc::REJECTED)),
                    Box::new(Value::List(fields)),
                )
            }
            DeliveryState::Released => Value::Described(
                Box::new(Value::Ulong(desc::RELEASED)),
                Box::new(Value::List(vec![])),
            ),
            DeliveryState::Modified { delivery_failed, undeliverable_here } => Value::Described(
                Box::new(Value::Ulong(desc::MODIFIED)),
                Box::new(Value::List(vec![
                    Value::Bool(*delivery_failed),
                    Value::Bool(*undeliverable_here),
                ])),
            ),
        }
    }

    /// Try to decode from a described value.
    pub fn decode_from(value: &Value) -> Option<Self> {
        let (desc_val, inner) = value.as_described()?;
        let code = desc_val.as_ulong()?;
        let fields = inner.as_list()?;
        match code {
            desc::ACCEPTED => Some(DeliveryState::Accepted),
            desc::RELEASED => Some(DeliveryState::Released),
            desc::REJECTED => Some(DeliveryState::Rejected {
                error_description: fields.first().and_then(|e| {
                    e.as_described().and_then(|(_, v)| v.as_list()).and_then(|l| {
                        l.get(1).and_then(|d| d.as_str().map(String::from))
                    })
                }),
            }),
            desc::MODIFIED => Some(DeliveryState::Modified {
                delivery_failed: fields.first().and_then(|v| v.as_bool()).unwrap_or(false),
                undeliverable_here: fields.get(1).and_then(|v| v.as_bool()).unwrap_or(false),
            }),
            _ => None,
        }
    }
}

// ── Typed encode helpers for outbound performatives ────────────────────────

/// Encode a Transfer performative + append payload as the message body.
/// `settled=true` means pre-settled (no Disposition expected back). `more=true`
/// marks this as a continuation frame of a multi-frame transfer (AMQP 1.0
/// §3.2); the recipient must accumulate payload until a frame with `more=false`.
#[allow(clippy::too_many_arguments)]
pub fn encode_transfer_frame(
    channel: u16,
    handle: u32,
    delivery_id: u32,
    delivery_tag: &[u8],
    payload: &[u8],
    settled: bool,
    message_format: u32,
    more: bool,
) -> Vec<u8> {
    // Transfer fields: handle, delivery_id, delivery_tag, message_format,
    // settled, more (indices 0..=5).
    let mut perf_body = Vec::new();
    encode_performative(desc::TRANSFER, &[
        Value::Uint(handle),
        Value::Uint(delivery_id),
        Value::Binary(delivery_tag.to_vec()),
        Value::Uint(message_format),
        Value::Bool(settled),
        Value::Bool(more),
    ], &mut perf_body);
    // The payload is appended directly after the performative body.
    perf_body.extend_from_slice(payload);
    let mut frame = Vec::new();
    crate::frame::encode_frame(crate::frame::TYPE_AMQP, channel, &perf_body, &mut frame);
    frame
}

/// Encode a Disposition performative.
pub fn encode_disposition_frame(
    channel: u16,
    role_is_receiver: bool, // true = broker telling client about its deliveries
    first: u32,
    last: Option<u32>,
    settled: bool,
    state: Option<&DeliveryState>,
) -> Vec<u8> {
    let state_val = state.map(|s| vec![s.encode_value()]).unwrap_or_default();
    let mut fields = vec![
        Value::Bool(role_is_receiver),
        Value::Uint(first),
    ];
    if let Some(l) = last {
        fields.push(Value::Uint(l));
    }
    // state field is at index 4 in the Disposition layout.
    // Pad with Null for missing fields up to the state slot.
    while fields.len() < 4 {
        fields.push(Value::Null);
    }
    fields.push(Value::List(state_val));
    fields.push(Value::Bool(settled));
    let mut perf_body = Vec::new();
    encode_performative(desc::DISPOSITION, &fields, &mut perf_body);
    let mut frame = Vec::new();
    crate::frame::encode_frame(crate::frame::TYPE_AMQP, channel, &perf_body, &mut frame);
    frame
}

/// Encode a Flow performative granting credit.
pub fn encode_flow_frame(
    channel: u16,
    handle: u32,
    link_credit: u32,
) -> Vec<u8> {
    let mut fields = vec![
        Value::Uint(0),       // next_incoming_id
        Value::Uint(65535),   // incoming_window
        Value::Uint(0),       // next_outgoing_id
        Value::Uint(65535),   // outgoing_window
        Value::Uint(handle),
        Value::Uint(link_credit),
    ];
    let _ = &mut fields;
    let mut perf_body = Vec::new();
    encode_performative(desc::FLOW, &fields, &mut perf_body);
    let mut frame = Vec::new();
    crate::frame::encode_frame(crate::frame::TYPE_AMQP, channel, &perf_body, &mut frame);
    frame
}

/// Encode an Attach response (broker echoing the client's attach).
pub fn encode_attach_frame(
    channel: u16,
    name: &str,
    handle: u32,
    role_is_receiver: bool, // broker's role
    address: &str,
) -> Vec<u8> {
    // Source/Target described values with address.
    let mk_source = || Value::Described(
        Box::new(Value::Ulong(0x28)),
        Box::new(Value::List(vec![Value::Str(address.into())])),
    );
    let mk_target = || Value::Described(
        Box::new(Value::Ulong(0x29)),
        Box::new(Value::List(vec![Value::Str(address.into())])),
    );
    let src = mk_source();
    let tgt = mk_target();
    let fields = vec![
        Value::Str(name.into()),
        Value::Uint(handle),
        Value::Bool(role_is_receiver),
        Value::Null, // snd-settle-mode
        Value::Null, // rcv-settle-mode
        src,
        tgt,
    ];
    let mut perf_body = Vec::new();
    encode_performative(desc::ATTACH, &fields, &mut perf_body);
    let mut frame = Vec::new();
    crate::frame::encode_frame(crate::frame::TYPE_AMQP, channel, &perf_body, &mut frame);
    frame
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
