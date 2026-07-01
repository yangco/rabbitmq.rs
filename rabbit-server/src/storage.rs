//! Data directory + durable-metadata WAL.
//!
//! 对位: deps/rabbit 的元数据持久化 (Khepri/mnesia metadata store). P4 MVP:
//! an append-only `meta.wal` of durable declare/bind/delete operations, replayed
//! on startup. No compaction (scope cut).

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::PathBuf;

use amqp_codec::domain::{read_table, write_table, FieldTable};
#[cfg(test)]
use amqp_codec::domain::FieldValue;
use bytes::{BufMut, BytesMut};
use rabbitmq_common::ExchangeType;

/// Root of the on-disk broker state. Default `./data`, overridden by
/// `RABBITMQ_RS_DATA`.
#[derive(Debug, Clone)]
pub struct DataDir {
    pub root: PathBuf,
}

impl DataDir {
    pub fn from_env() -> Self {
        let root = std::env::var("RABBITMQ_RS_DATA")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("./data"));
        DataDir { root }
    }
    pub fn new(root: PathBuf) -> Self {
        DataDir { root }
    }
    pub fn queues_dir(&self) -> PathBuf {
        self.root.join("queues")
    }
    pub fn queue_dir(&self, queue: &str) -> PathBuf {
        self.queues_dir().join(queue)
    }
    /// Per-quorum-queue Raft persistence dir: `<root>/quorum/<queue>/`.
    pub fn quorum_dir(&self, queue: &str) -> PathBuf {
        self.root.join("quorum").join(queue)
    }
    /// Metadata Raft persistence dir: `<root>/cluster/`.
    pub fn cluster_dir(&self) -> PathBuf {
        self.root.join("cluster")
    }
    pub fn meta_wal(&self) -> PathBuf {
        self.root.join("meta.wal")
    }
}

const OP_DECLARE_EXCHANGE: u8 = 1;
const OP_DELETE_EXCHANGE: u8 = 2;
const OP_DECLARE_QUEUE: u8 = 3;
const OP_DELETE_QUEUE: u8 = 4;
const OP_BIND: u8 = 5;

fn exchange_type_byte(et: ExchangeType) -> u8 {
    match et {
        ExchangeType::Direct => 0,
        ExchangeType::Fanout => 1,
        ExchangeType::Topic => 2,
        ExchangeType::Headers => 3,
    }
}
fn exchange_type_from_byte(b: u8) -> Option<ExchangeType> {
    match b {
        0 => Some(ExchangeType::Direct),
        1 => Some(ExchangeType::Fanout),
        2 => Some(ExchangeType::Topic),
        3 => Some(ExchangeType::Headers),
        _ => None,
    }
}

/// A persisted durable-metadata operation.
#[derive(Debug, Clone, PartialEq)]
pub enum MetaOp {
    DeclareExchange {
        name: String,
        exchange_type: ExchangeType,
        durable: bool,
    },
    DeleteExchange {
        name: String,
    },
    DeclareQueue {
        name: String,
        durable: bool,
        exclusive: bool,
        auto_delete: bool,
    },
    DeleteQueue {
        name: String,
    },
    Bind {
        queue: String,
        exchange: String,
        routing_key: String,
        arguments: FieldTable,
    },
}

/// Append-only WAL of durable metadata operations.
pub struct MetaWal {
    path: PathBuf,
}

impl MetaWal {
    pub fn new(path: PathBuf) -> Self {
        MetaWal { path }
    }

    fn open_append(&self) -> std::io::Result<File> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
    }

    pub fn append(&self, op: &MetaOp) -> std::io::Result<()> {
        let mut buf = BytesMut::new();
        match op {
            MetaOp::DeclareExchange {
                name,
                exchange_type,
                durable,
            } => {
                buf.put_u8(OP_DECLARE_EXCHANGE);
                put_str(&mut buf, name);
                buf.put_u8(exchange_type_byte(*exchange_type));
                buf.put_u8(*durable as u8);
            }
            MetaOp::DeleteExchange { name } => {
                buf.put_u8(OP_DELETE_EXCHANGE);
                put_str(&mut buf, name);
            }
            MetaOp::DeclareQueue {
                name,
                durable,
                exclusive,
                auto_delete,
            } => {
                buf.put_u8(OP_DECLARE_QUEUE);
                put_str(&mut buf, name);
                buf.put_u8(*durable as u8);
                buf.put_u8(*exclusive as u8);
                buf.put_u8(*auto_delete as u8);
            }
            MetaOp::DeleteQueue { name } => {
                buf.put_u8(OP_DELETE_QUEUE);
                put_str(&mut buf, name);
            }
            MetaOp::Bind {
                queue,
                exchange,
                routing_key,
                arguments,
            } => {
                buf.put_u8(OP_BIND);
                put_str(&mut buf, queue);
                put_str(&mut buf, exchange);
                put_str(&mut buf, routing_key);
                write_table(&mut buf, arguments);
            }
        }
        let mut f = self.open_append()?;
        f.write_all(&buf)?;
        f.flush()?;
        // No per-op fsync — batch sync runs periodically (P9).
        Ok(())
    }

    /// Batch-fsync the WAL file. Called periodically by the broker (P9).
    pub fn sync(&self) -> std::io::Result<()> {
        if let Ok(f) = OpenOptions::new().write(true).open(&self.path) {
            let _ = f.sync_all();
        }
        Ok(())
    }

    /// Compact the WAL by rewriting it with only the current live ops (snapshot
    /// replacement). Prevents unbounded growth from declare/delete cycles.
    /// 对位: Khepri snapshot compaction. P9: method available; auto-trigger
    /// (threshold/timer) is a later hardening.
    pub fn compact(&self, ops: &[MetaOp]) -> std::io::Result<()> {
        let tmp = self.path.with_extension("wal.tmp");
        let _ = std::fs::remove_file(&tmp); // clean any stale temp
        let tmp_wal = MetaWal::new(tmp.clone());
        for op in ops {
            tmp_wal.append(op)?;
        }
        tmp_wal.sync()?; // fsync the compacted WAL
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }

    /// Replay every recorded op in order.
    pub fn replay(&self) -> std::io::Result<Vec<MetaOp>> {
        let mut buf = Vec::new();
        match File::open(&self.path) {
            Ok(mut f) => {
                f.read_to_end(&mut buf)?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e),
        }
        let mut i = 0;
        let mut ops = Vec::new();
        while i < buf.len() {
            let op_tag = buf[i];
            let rest = &mut &buf[i + 1..];
            let before = rest.len();
            match parse_op(op_tag, rest) {
                Ok(op) => {
                    // Advance past the tag byte + the bytes the op consumed.
                    i += 1 + (before - rest.len());
                    ops.push(op);
                }
                Err(_) => {
                    // A truncated trailing record (torn write mid-fsync) or an
                    // unknown op tag: keep the valid prefix already parsed and
                    // stop. A mid-stream corruption would also stop here; that's
                    // an acceptable MVP tradeoff vs aborting all recovery.
                    break;
                }
            }
        }
        Ok(ops)
    }
}

/// Parse one metadata op from `rest`. Returns Err on a short/truncated record
/// (torn tail) or an unknown op tag.
fn parse_op(tag: u8, rest: &mut &[u8]) -> std::io::Result<MetaOp> {
    match tag {
        OP_DECLARE_EXCHANGE => {
            let name = read_str(rest)?;
            let et = read_u8(rest)
                .and_then(|b| exchange_type_from_byte(b).ok_or_else(truncated))?;
            let durable = read_u8(rest)? != 0;
            Ok(MetaOp::DeclareExchange {
                name,
                exchange_type: et,
                durable,
            })
        }
        OP_DELETE_EXCHANGE => {
            let name = read_str(rest)?;
            Ok(MetaOp::DeleteExchange { name })
        }
        OP_DECLARE_QUEUE => {
            let name = read_str(rest)?;
            let durable = read_u8(rest)? != 0;
            let exclusive = read_u8(rest)? != 0;
            let auto_delete = read_u8(rest)? != 0;
            Ok(MetaOp::DeclareQueue {
                name,
                durable,
                exclusive,
                auto_delete,
            })
        }
        OP_DELETE_QUEUE => {
            let name = read_str(rest)?;
            Ok(MetaOp::DeleteQueue { name })
        }
        OP_BIND => {
            let queue = read_str(rest)?;
            let exchange = read_str(rest)?;
            let routing_key = read_str(rest)?;
            let arguments = read_table(rest).map_err(|_| truncated())?;
            Ok(MetaOp::Bind {
                queue,
                exchange,
                routing_key,
                arguments,
            })
        }
        _ => Err(truncated()),
    }
}

fn put_str(buf: &mut BytesMut, s: &str) {
    let b = s.as_bytes();
    buf.put_u16(b.len() as u16);
    buf.put_slice(b);
}

fn read_str(buf: &mut &[u8]) -> std::io::Result<String> {
    let len = read_u16(buf)? as usize;
    if buf.len() < len {
        return Err(truncated());
    }
    let s = String::from_utf8(buf[..len].to_vec()).map_err(|_| truncated())?;
    *buf = &buf[len..];
    Ok(s)
}
fn read_u8(buf: &mut &[u8]) -> std::io::Result<u8> {
    if buf.is_empty() {
        return Err(truncated());
    }
    let v = buf[0];
    *buf = &buf[1..];
    Ok(v)
}
fn read_u16(buf: &mut &[u8]) -> std::io::Result<u16> {
    if buf.len() < 2 {
        return Err(truncated());
    }
    let v = u16::from_be_bytes([buf[0], buf[1]]);
    *buf = &buf[2..];
    Ok(v)
}

fn truncated() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, "truncated meta.wal record")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_wal() -> (tempfile::TempDir, MetaWal) {
        let tmp = tempfile::tempdir().unwrap();
        let wal = MetaWal::new(tmp.path().join("meta.wal"));
        (tmp, wal)
    }

    #[test]
    fn declare_queue_round_trips() {
        let (_tmp, wal) = tmp_wal();
        wal.append(&MetaOp::DeclareQueue {
            name: "q".into(),
            durable: true,
            exclusive: false,
            auto_delete: false,
        })
        .unwrap();
        let ops = wal.replay().unwrap();
        assert_eq!(ops.len(), 1);
        assert_eq!(
            ops[0],
            MetaOp::DeclareQueue {
                name: "q".into(),
                durable: true,
                exclusive: false,
                auto_delete: false,
            }
        );
    }

    #[test]
    fn bind_round_trips_with_arguments() {
        let (_tmp, wal) = tmp_wal();
        let mut args = FieldTable::new();
        args.push("x-match", FieldValue::LongString(b"all".to_vec()));
        wal.append(&MetaOp::Bind {
            queue: "q".into(),
            exchange: "hx".into(),
            routing_key: "".into(),
            arguments: args.clone(),
        })
        .unwrap();
        let ops = wal.replay().unwrap();
        assert_eq!(ops.len(), 1);
        match &ops[0] {
            MetaOp::Bind {
                queue, exchange, arguments, ..
            } => {
                assert_eq!(queue, "q");
                assert_eq!(exchange, "hx");
                assert_eq!(arguments.get("x-match"), args.get("x-match"));
            }
            _ => panic!("expected Bind"),
        }
    }

    #[test]
    fn multiple_ops_in_order() {
        let (_tmp, wal) = tmp_wal();
        wal.append(&MetaOp::DeclareExchange {
            name: "dx".into(),
            exchange_type: ExchangeType::Direct,
            durable: true,
        })
        .unwrap();
        wal.append(&MetaOp::DeclareQueue {
            name: "q".into(),
            durable: true,
            exclusive: false,
            auto_delete: false,
        })
        .unwrap();
        wal.append(&MetaOp::Bind {
            queue: "q".into(),
            exchange: "dx".into(),
            routing_key: "rk".into(),
            arguments: FieldTable::new(),
        })
        .unwrap();
        let ops = wal.replay().unwrap();
        assert_eq!(ops.len(), 3);
        assert!(matches!(ops[0], MetaOp::DeclareExchange { .. }));
        assert!(matches!(ops[1], MetaOp::DeclareQueue { .. }));
        assert!(matches!(ops[2], MetaOp::Bind { .. }));
    }

    #[test]
    fn replay_missing_file_is_empty() {
        let wal = MetaWal::new(PathBuf::from("/does/not/exist/meta.wal"));
        assert!(wal.replay().unwrap().is_empty());
    }
}
