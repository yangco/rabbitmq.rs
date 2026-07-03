//! 2-node quorum-queue raft replication via the unified per-node RPC transport.
//!
//! Node A seeds a {A,B} quorum-queue raft group; node B joins (no initialize).
//! An `UpdateConfig` + `Enqueue` written on A (leader) must replicate to B's
//! applied state machine. This is the per-quorum-queue analogue of
//! `rabbit-cluster/tests/two_node_metadata.rs`.

use bytes::Bytes;
use rabbit_quorum_queue::storage::Node;
use rabbit_quorum_queue::types::{Msg, QueueConfig};
use rabbit_quorum_queue::{QuorumCommand, QuorumRaft};
use rabbit_server::node_rpc::{new_quorum_registry, new_stream_registry, serve_node_rpc, QuorumFactory};
use std::collections::BTreeMap;
use std::time::Duration;

fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    addr.to_string()
}

fn msg(id: u64, p: u8) -> Msg {
    Msg {
        id,
        priority: p,
        body: Bytes::from_static(b"hi"),
        properties: Bytes::new(),
        expiry_ts: None,
        delivery_count: 0,
        checked_out_at: 0,
        exchange: "".into(),
        routing_key: "".into(),
    }
}

#[tokio::test]
async fn two_nodes_replicate_quorum_enqueue() {
    let _ = tracing_subscriber::fmt()
        .with_target(false)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
    let pa = free_addr();
    let pb = free_addr();
    let queue = "q".to_string();

    // Node A: seed the {1,2} quorum-queue raft group.
    let mut members: BTreeMap<u64, Node> = BTreeMap::new();
    members.insert(1, Node { addr: pa.clone() });
    members.insert(2, Node { addr: pb.clone() });
    let raft_a = QuorumRaft::bootstrap_group(1, members, QuorumFactory { queue: queue.clone() })
        .await
        .expect("bootstrap_group A");
    let reg_a = new_quorum_registry();
    reg_a.write().await.insert(queue.clone(), raft_a.raft().clone());
    {
        let pa = pa.clone();
        let reg = reg_a.clone();
        tokio::spawn(async move { serve_node_rpc(&pa, None, reg, new_stream_registry()).await; });
    }

    // Node B: join (no initialize); A adds it via the replicated membership.
    let raft_b = QuorumRaft::join_group(2, QuorumFactory { queue: queue.clone() })
        .await
        .expect("join_group B");
    let reg_b = new_quorum_registry();
    reg_b.write().await.insert(queue.clone(), raft_b.raft().clone());
    {
        let pb = pb.clone();
        let reg = reg_b.clone();
        tokio::spawn(async move { serve_node_rpc(&pb, None, reg, new_stream_registry()).await; });
    }

    // Wait for A to become leader.
    let mut leader = false;
    for _ in 0..100 {
        if raft_a.raft().metrics().borrow().current_leader == Some(1) {
            leader = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(leader, "node A did not become leader of the quorum group");

    // Write on A (leader).
    raft_a
        .submit(QuorumCommand::UpdateConfig {
            config: QueueConfig { max_priority: Some(9), ..Default::default() },
        })
        .await
        .expect("UpdateConfig");
    raft_a
        .submit(QuorumCommand::Enqueue { enqueuer: 1, seq: 1, msg: msg(0, 5) })
        .await
        .expect("Enqueue");

    // Poll B's applied SM until the enqueue replicates.
    let mut replicated = false;
    for _ in 0..100 {
        if !raft_b.store().priority_lengths().await.is_empty() {
            replicated = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        replicated,
        "quorum Enqueue did not replicate to node B via the unified transport"
    );
}
