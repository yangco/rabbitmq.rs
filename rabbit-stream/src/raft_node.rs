//! Stream queue Raft node wrapper.
//!
//! Mirrors `rabbit_quorum_queue::raft_node::QuorumRaft`: bootstrap (single /
//! multi-member) + command submission. The network factory is caller-supplied
//! (a stub for single-node tests, the real TCP transport for multi-node).
//!
//! 对位: osiris `ra` cluster start.

use std::collections::BTreeMap;
use std::sync::Arc;

use openraft::network::{RaftNetwork, RaftNetworkFactory, RPCOption};
use openraft::{
    error::{InstallSnapshotError, RaftError, RPCError, Unreachable},
    raft::{AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
           InstallSnapshotResponse, VoteRequest, VoteResponse},
    Config, Raft,
};

use crate::storage::{Node, NodeId, StreamStore, StreamTypeConfig};
use crate::types::{ApplyOutcome, StreamCommand};

// ---- Stub network (single-node tests; no peers → RPCs never fire) ----

#[derive(Clone, Default)]
pub struct StreamNetwork;

#[derive(Clone, Default)]
pub struct StreamNetClient;

impl RaftNetworkFactory<StreamTypeConfig> for StreamNetwork {
    type Network = StreamNetClient;
    async fn new_client(&mut self, _target: NodeId, _node: &Node) -> Self::Network {
        StreamNetClient
    }
}

impl RaftNetwork<StreamTypeConfig> for StreamNetClient {
    async fn append_entries(
        &mut self,
        _rpc: AppendEntriesRequest<StreamTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, Node, RaftError<NodeId>>> {
        Err(RPCError::Unreachable(Unreachable::new(&any_error())))
    }
    async fn install_snapshot(
        &mut self,
        _rpc: InstallSnapshotRequest<StreamTypeConfig>,
        _option: RPCOption,
    ) -> Result<InstallSnapshotResponse<NodeId>, RPCError<NodeId, Node, RaftError<NodeId, InstallSnapshotError>>>
    {
        Err(RPCError::Unreachable(Unreachable::new(&any_error())))
    }
    async fn vote(
        &mut self,
        _rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RPCError<NodeId, Node, RaftError<NodeId>>> {
        Err(RPCError::Unreachable(Unreachable::new(&any_error())))
    }
}

fn any_error() -> openraft::anyerror::AnyError {
    openraft::anyerror::AnyError::error("stub network: unreachable")
}

// ---- StreamRaft wrapper ----

/// Raft group wrapper around `openraft::Raft<StreamTypeConfig>` for one stream.
/// Clone: both `Raft` and `StreamStore` are cheaply cloneable (Arc-backed).
#[derive(Clone)]
pub struct StreamRaft {
    raft: Raft<StreamTypeConfig>,
    store: StreamStore,
}

impl StreamRaft {
    async fn build_with_network<N: RaftNetworkFactory<StreamTypeConfig>>(
        node_id: NodeId,
        network: N,
        dir: Option<std::path::PathBuf>,
    ) -> Result<(Raft<StreamTypeConfig>, StreamStore), Box<dyn std::error::Error + Send + Sync>> {
        let config = Arc::new(
            Config {
                heartbeat_interval: 500,
                election_timeout_min: 1500,
                election_timeout_max: 3000,
                ..Default::default()
            }
            .validate()?,
        );
        let store = match dir {
            Some(d) => StreamStore::open(d)?,
            None => StreamStore::new(),
        };
        let raft = Raft::new(node_id, config, network, store.clone(), store.clone())
            .await
            .map_err(|e| format!("Raft::new failed: {e:?}"))?;
        Ok((raft, store))
    }

    /// Single-node bootstrap (stub network). For single-node unit tests.
    pub async fn bootstrap_single(
        node_id: NodeId,
        addr: String,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::bootstrap_single_with(node_id, addr, None).await
    }

    pub async fn bootstrap_single_with(
        node_id: NodeId,
        addr: String,
        dir: Option<std::path::PathBuf>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let (raft, store) = Self::build_with_network(node_id, StreamNetwork, dir).await?;
        if store.is_empty().await {
            let mut members = BTreeMap::new();
            members.insert(node_id, Node { addr });
            raft.initialize(members)
                .await
                .map_err(|e| format!("Raft::initialize failed: {e:?}"))?;
        }
        Ok(StreamRaft { raft, store })
    }

    /// Seed a multi-member raft group (init members). Caller registers the
    /// returned handle in the node's stream registry.
    pub async fn bootstrap_group<N: RaftNetworkFactory<StreamTypeConfig>>(
        node_id: NodeId,
        members: BTreeMap<NodeId, Node>,
        network: N,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::bootstrap_group_with(node_id, members, network, None).await
    }

    pub async fn bootstrap_group_with<N: RaftNetworkFactory<StreamTypeConfig>>(
        node_id: NodeId,
        members: BTreeMap<NodeId, Node>,
        network: N,
        dir: Option<std::path::PathBuf>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let (raft, store) = Self::build_with_network(node_id, network, dir).await?;
        if store.is_empty().await {
            raft.initialize(members)
                .await
                .map_err(|e| format!("Raft::initialize failed: {e:?}"))?;
        }
        Ok(StreamRaft { raft, store })
    }

    /// Join an existing group (no `initialize`).
    pub async fn join_group<N: RaftNetworkFactory<StreamTypeConfig>>(
        node_id: NodeId,
        network: N,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::join_group_with(node_id, network, None).await
    }

    pub async fn join_group_with<N: RaftNetworkFactory<StreamTypeConfig>>(
        node_id: NodeId,
        network: N,
        dir: Option<std::path::PathBuf>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let (raft, store) = Self::build_with_network(node_id, network, dir).await?;
        Ok(StreamRaft { raft, store })
    }

    /// Submit a command through the raft log; returns the SM's `ApplyOutcome`.
    /// Waits for the local raft to become leader first (covers the
    /// post-bootstrap election window on a freshly-declared stream).
    pub async fn submit(
        &self,
        cmd: StreamCommand,
    ) -> Result<ApplyOutcome, Box<dyn std::error::Error + Send + Sync>> {
        use openraft::ServerState;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if self.raft.metrics().borrow().state == ServerState::Leader {
                break;
            }
            if std::time::Instant::now() > deadline {
                return Err("no leader elected within 5s".into());
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let resp = self
            .raft
            .client_write(cmd)
            .await
            .map_err(|e| format!("client_write failed: {e:?}"))?;
        Ok(resp.data)
    }

    pub fn raft(&self) -> &Raft<StreamTypeConfig> {
        &self.raft
    }
    pub fn store(&self) -> &StreamStore {
        &self.store
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::StreamCommand;
    use bytes::Bytes;
    use std::time::Duration;

    #[tokio::test]
    async fn submit_append_returns_offset() {
        let raft = StreamRaft::bootstrap_single(1, "127.0.0.1:0".into())
            .await
            .expect("bootstrap");
        // Single-node elects near-instantly; one short sleep guards scheduler delay.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let outcome = raft
            .submit(StreamCommand::Append {
                publisher: 1,
                publishing_id: 1,
                body: Bytes::from_static(b"hi"),
                properties: Bytes::new(), filter_values: Default::default(),
            })
            .await
            .expect("Append");
        assert!(
            matches!(outcome, ApplyOutcome::Appended { offset: 1 }),
            "expected Appended offset 1, got {outcome:?}"
        );
    }
}
