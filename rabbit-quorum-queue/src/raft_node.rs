//! Quorum queue Raft node wrapper.
//!
//! Wraps `openraft::Raft<QuorumTypeConfig>`: single-node bootstrap + command
//! submission. Mirrors `rabbit_cluster::create_single_node` for the config /
//! `Raft::new` / `initialize` shape, swapping in `QuorumStore` and a stub
//! `QuorumNetwork` (no peers → RPC methods never fire).
//!
//! 对位: deps/rabbit/src/rabbit_quorum_queue.erl start/2.

use std::collections::BTreeMap;
use std::sync::Arc;

use openraft::network::{RaftNetwork, RaftNetworkFactory, RPCOption};
use openraft::{
    error::{InstallSnapshotError, RaftError, RPCError, Unreachable},
    raft::{AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
           InstallSnapshotResponse, VoteRequest, VoteResponse},
    Config, Raft,
};

use crate::storage::{Node, NodeId, QuorumStore, QuorumTypeConfig};
use crate::types::{ApplyOutcome, QuorumCommand};

// ---- Network (stub; real TCP transport arrives in Phase 1) ----
//
// Single-node raft groups issue no peer RPCs, so every method returns
// `Unreachable`. The shape mirrors `rabbit_cluster::ClusterNetwork` /
// `ClusterNetClient` exactly (same trait impls, same error construction) so
// the eventual real transport can swap in identically.

#[derive(Clone, Default)]
pub struct QuorumNetwork;

#[derive(Clone, Default)]
pub struct QuorumNetClient;

impl RaftNetworkFactory<QuorumTypeConfig> for QuorumNetwork {
    type Network = QuorumNetClient;

    async fn new_client(&mut self, _target: NodeId, _node: &Node) -> Self::Network {
        QuorumNetClient
    }
}

impl RaftNetwork<QuorumTypeConfig> for QuorumNetClient {
    async fn append_entries(
        &mut self,
        _rpc: AppendEntriesRequest<QuorumTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, Node, RaftError<NodeId>>> {
        Err(RPCError::Unreachable(Unreachable::new(&any_error())))
    }

    async fn install_snapshot(
        &mut self,
        _rpc: InstallSnapshotRequest<QuorumTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, Node, RaftError<NodeId, InstallSnapshotError>>,
    > {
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

// ---- QuorumRaft wrapper ----

/// Single-node (for now) raft group wrapper around `openraft::Raft<QuorumTypeConfig>`.
///
/// `bootstrap_single` builds a single-member cluster and lets the node elect
/// itself leader; `submit` drives a `QuorumCommand` through the raft log and
/// returns the `ApplyOutcome` the state machine produced.
pub struct QuorumRaft {
    raft: Raft<QuorumTypeConfig>,
}

impl QuorumRaft {
    /// Bootstrap a single-node raft group.
    ///
    /// `addr` is the node's advertised address (unused on the wire in
    /// single-node mode but recorded in membership, matching
    /// `rabbit_cluster::create_single_node`).
    pub async fn bootstrap_single(
        node_id: NodeId,
        addr: String,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let config = Arc::new(
            Config {
                heartbeat_interval: 500,
                election_timeout_min: 1500,
                election_timeout_max: 3000,
                ..Default::default()
            }
            .validate()?,
        );
        // openraft v2 takes log-store and sm-store separately, by value (the
        // traits are implemented on `QuorumStore`, not `Arc<QuorumStore>` —
        // same shape as `rabbit_cluster::MemStore`). `QuorumStore` is cheaply
        // cloneable (inner state is behind an `Arc<RwLock<..>>`), so the two
        // clones share the same backing state, exactly as `create_single_node`
        // does for `MemStore`.
        let store = QuorumStore::new();
        let raft = Raft::new(
            node_id,
            config,
            QuorumNetwork,
            store.clone(),
            store.clone(),
        )
        .await
        .map_err(|e| format!("Raft::new failed: {e:?}"))?;

        let mut members = BTreeMap::new();
        members.insert(node_id, Node { addr });
        raft.initialize(members)
            .await
            .map_err(|e| format!("Raft::initialize failed: {e:?}"))?;

        Ok(QuorumRaft { raft })
    }

    /// Submit a command through the raft log and return the SM's `ApplyOutcome`.
    pub async fn submit(
        &self,
        cmd: QuorumCommand,
    ) -> Result<ApplyOutcome, Box<dyn std::error::Error + Send + Sync>> {
        // openraft 0.9 `client_write` takes `D` directly; it wraps the payload
        // as `EntryPayload::Normal` internally. `resp.data` is the `R`
        // (`ApplyOutcome`) the SM returned from `apply`.
        let resp = self
            .raft
            .client_write(cmd)
            .await
            .map_err(|e| format!("client_write failed: {e:?}"))?;
        Ok(resp.data)
    }

    /// Borrow the underlying openraft handle (host actor needs it for metrics,
    /// membership changes, shutdown).
    pub fn raft(&self) -> &Raft<QuorumTypeConfig> {
        &self.raft
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Msg, QueueConfig};
    use bytes::Bytes;

    fn msg(priority: u8) -> Msg {
        Msg {
            id: 0,
            priority,
            body: Bytes::from_static(b"hi"),
            properties: Bytes::new(),
            expiry_ts: None,
            delivery_count: 0,
            exchange: "".into(),
            routing_key: "".into(),
        }
    }

    // RED → GREEN: bootstrap a single-node group, drive UpdateConfig + Enqueue
    // + QueryStats through the raft log, and assert the SM saw the enqueue.
    #[tokio::test]
    async fn submit_enqueue_then_stats() {
        let raft = QuorumRaft::bootstrap_single(1, "127.0.0.1:0".into())
            .await
            .expect("bootstrap");

        // Single-node elects itself near-instantly; one short sleep guards the
        // rare scheduler-delay case before the first client_write lands.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let cfg = QueueConfig {
            max_priority: Some(9),
            ..Default::default()
        };
        let _ = raft
            .submit(QuorumCommand::UpdateConfig { config: cfg })
            .await
            .expect("UpdateConfig");

        let _ = raft
            .submit(QuorumCommand::Enqueue {
                enqueuer: 1,
                seq: 1,
                msg: msg(5),
            })
            .await
            .expect("Enqueue");

        let outcome = raft
            .submit(QuorumCommand::QueryStats)
            .await
            .expect("QueryStats");

        assert!(
            matches!(outcome, ApplyOutcome::Stats { len: 1, .. }),
            "expected Stats with len=1, got {outcome:?}"
        );
    }
}
