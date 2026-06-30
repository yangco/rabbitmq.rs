//! Cluster inter-node TCP transport for Raft RPCs.
//!
//! 对位: distributed Erlang's net_tcp + rabbit_peer_discovery. Each node
//! listens on a cluster port (:5673). Raft RPCs are serialized as JSON over
//! a short-lived TCP connection (request → response → close).

use std::collections::BTreeMap;
use std::sync::Arc;

use openraft::error::{InstallSnapshotError, RaftError, RPCError, Unreachable};
use openraft::network::{RaftNetwork, RaftNetworkFactory, RPCOption};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::BasicNode;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;
use tracing::{error, info, warn};

use crate::{ClusterConfig, NodeId};

/// Wire envelope for Raft RPCs over TCP.
#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "type")]
enum RpcMessage {
    AppendEntries { rpc: AppendEntriesRequest<ClusterConfig> },
    Vote { rpc: VoteRequest<u64> },
    InstallSnapshot { rpc: InstallSnapshotRequest<ClusterConfig> },
}

/// Wire envelope for Raft RPC responses.
#[derive(Serialize, Deserialize, Debug)]
#[serde(untagged)]
enum RpcReply {
    AppendEntries(serde_json::Value),
    Vote(serde_json::Value),
    InstallSnapshot(serde_json::Value),
    Error { error: String },
}

/// Shared cluster state: node addresses + the local Raft handle.
pub struct ClusterTransport {
    /// NodeId → "host:cluster_port".
    nodes: Arc<RwLock<BTreeMap<NodeId, BasicNode>>>,
    /// This node's Raft instance (for handling incoming RPCs).
    raft: Option<crate::Raft>,
}

impl ClusterTransport {
    pub fn new() -> Self {
        Self {
            nodes: Arc::new(RwLock::new(BTreeMap::new())),
            raft: None,
        }
    }

    pub fn with_raft(raft: crate::Raft) -> Self {
        Self {
            nodes: Arc::new(RwLock::new(BTreeMap::new())),
            raft: Some(raft),
        }
    }

    pub async fn add_node(&self, id: NodeId, node: BasicNode) {
        self.nodes.write().await.insert(id, node);
    }

    pub async fn node_addr(&self, id: NodeId) -> Option<String> {
        self.nodes.read().await.get(&id).map(|n| n.addr.clone())
    }
}

impl Default for ClusterTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for ClusterTransport {
    fn clone(&self) -> Self {
        Self {
            nodes: self.nodes.clone(),
            raft: self.raft.clone(),
        }
    }
}

/// A client connection to a single target node.
pub struct ClusterClient {
    addr: String,
}

impl RaftNetworkFactory<ClusterConfig> for ClusterTransport {
    type Network = ClusterClient;

    async fn new_client(&mut self, _target: NodeId, node: &BasicNode) -> Self::Network {
        ClusterClient {
            addr: node.addr.clone(),
        }
    }
}

fn net_err<E: std::fmt::Display>(e: E) -> RPCError<u64, BasicNode, RaftError<u64>> {
    let err = openraft::anyerror::AnyError::error(e.to_string());
    RPCError::Unreachable(Unreachable::new(&err))
}

fn net_err_snap<E: std::fmt::Display>(e: E) -> RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>> {
    let err = openraft::anyerror::AnyError::error(e.to_string());
    RPCError::Unreachable(Unreachable::new(&err))
}

async fn rpc_roundtrip(addr: &str, msg: &RpcMessage) -> Result<serde_json::Value, String> {
    let mut stream = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("connect to {addr} failed: {e}"))?;

    // Write: 4-byte len + JSON payload.
    let payload = serde_json::to_vec(msg).map_err(|e| format!("serialize: {e}"))?;
    let len = payload.len() as u32;
    stream
        .write_all(&len.to_be_bytes())
        .await
        .map_err(|e| format!("write len: {e}"))?;
    stream
        .write_all(&payload)
        .await
        .map_err(|e| format!("write body: {e}"))?;
    stream.flush().await.map_err(|e| format!("flush: {e}"))?;

    // Read: 4-byte len + JSON response.
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .await
        .map_err(|e| format!("read len: {e}"))?;
    let resp_len = u32::from_be_bytes(len_buf) as usize;
    let mut resp_buf = vec![0u8; resp_len];
    stream
        .read_exact(&mut resp_buf)
        .await
        .map_err(|e| format!("read body: {e}"))?;

    let reply: RpcReply = serde_json::from_slice(&resp_buf).map_err(|e| format!("deserialize: {e}"))?;
    match reply {
        RpcReply::Error { error } => Err(error),
        other => Ok(serde_json::to_value(&other).unwrap_or_default()),
    }
}

impl RaftNetwork<ClusterConfig> for ClusterClient {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<ClusterConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        let reply = rpc_roundtrip(&self.addr, &RpcMessage::AppendEntries { rpc })
            .await
            .map_err(net_err)?;
        serde_json::from_value(reply).map_err(net_err)
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<ClusterConfig>,
        _option: RPCOption,
    ) -> Result<InstallSnapshotResponse<u64>, RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>> {
        let reply = rpc_roundtrip(&self.addr, &RpcMessage::InstallSnapshot { rpc })
            .await
            .map_err(net_err_snap)?;
        serde_json::from_value(reply).map_err(net_err_snap)
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        _option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        let reply = rpc_roundtrip(&self.addr, &RpcMessage::Vote { rpc })
            .await
            .map_err(net_err)?;
        serde_json::from_value(reply).map_err(net_err)
    }
}

/// Start the cluster TCP server that receives Raft RPCs from other nodes.
/// Runs until the Raft instance stops.
pub async fn serve_cluster_rpc(bind: &str, raft: crate::Raft) {
    let listener = match TcpListener::bind(bind).await {
        Ok(l) => {
            info!(%bind, "cluster RPC listening");
            l
        }
        Err(e) => {
            error!(%bind, error = ?e, "failed to bind cluster listener");
            return;
        }
    };
    loop {
        match listener.accept().await {
            Ok((mut stream, peer)) => {
                let raft = raft.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_rpc(&mut stream, &raft).await {
                        warn!(%peer, error = ?e, "cluster RPC handler error");
                    }
                });
            }
            Err(e) => {
                error!(error = ?e, "cluster accept failed");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    }
}

/// Handle one incoming Raft RPC.
async fn handle_rpc(
    stream: &mut TcpStream,
    raft: &crate::Raft,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Read request.
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).await?;
    let msg: RpcMessage = serde_json::from_slice(&buf)?;

    // Process + build reply.
    let reply = match msg {
        RpcMessage::AppendEntries { rpc } => {
            match raft.append_entries(rpc).await {
                Ok(resp) => serde_json::to_value(&resp)?,
                Err(e) => serde_json::to_value(&RpcReply::Error {
                    error: format!("{e:?}"),
                })?,
            }
        }
        RpcMessage::Vote { rpc } => {
            match raft.vote(rpc).await {
                Ok(resp) => serde_json::to_value(&resp)?,
                Err(e) => serde_json::to_value(&RpcReply::Error {
                    error: format!("{e:?}"),
                })?,
            }
        }
        RpcMessage::InstallSnapshot { rpc } => {
            match raft.install_snapshot(rpc).await {
                Ok(resp) => serde_json::to_value(&resp)?,
                Err(e) => serde_json::to_value(&RpcReply::Error {
                    error: format!("{e:?}"),
                })?,
            }
        }
    };

    // Write response.
    let payload = serde_json::to_vec(&reply)?;
    let resp_len = payload.len() as u32;
    stream.write_all(&resp_len.to_be_bytes()).await?;
    stream.write_all(&payload).await?;
    stream.flush().await?;
    Ok(())
}
