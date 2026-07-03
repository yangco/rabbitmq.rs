//! Leader auto-forwarding: a write submitted on a follower transparently
//! forwards to the leader and commits.
//!
//! Two nodes form a {1,2} quorum-queue group. Node 1 leads. A call to
//! `submit_with_forward` on node 2's raft (a follower) must resolve the leader
//! from the group membership, forward the command to node 1, and return the
//! leader's `ApplyOutcome`. The committed entry then replicates back to node 2.

use bytes::Bytes;
use rabbit_quorum_queue::storage::Node;
use rabbit_quorum_queue::types::{Msg, QueueConfig};
use rabbit_quorum_queue::{ApplyOutcome, QuorumCommand, QuorumRaft};
use rabbit_server::node_rpc::{new_quorum_registry, new_stream_registry, serve_node_rpc, submit_with_forward, QuorumFactory};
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
async fn follower_write_forwards_to_leader() {
    let _ = tracing_subscriber::fmt()
        .with_target(false)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
    let pa = free_addr();
    let pb = free_addr();
    let queue = "q".to_string();

    let mut members: BTreeMap<u64, Node> = BTreeMap::new();
    members.insert(1, Node { addr: pa.clone() });
    members.insert(2, Node { addr: pb.clone() });

    // Node 1: seed + leader.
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

    // Node 2: follower.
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

    // Wait for node 1 to lead.
    for _ in 0..200 {
        if raft_a.raft().metrics().borrow().current_leader == Some(1) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        raft_a.raft().metrics().borrow().current_leader,
        Some(1),
        "node 1 should lead"
    );

    // Config first (on the leader, direct).
    raft_a
        .submit(QuorumCommand::UpdateConfig {
            config: QueueConfig { max_priority: Some(9), ..Default::default() },
        })
        .await
        .expect("UpdateConfig");

    // Submit an Enqueue through node 2 (the follower) via the forwarding wrapper.
    let outcome = submit_with_forward(
        &raft_b,
        &queue,
        QuorumCommand::Enqueue { enqueuer: 2, seq: 1, msg: msg(0, 5) },
    )
    .await
    .expect("forwarded submit");

    assert!(
        matches!(outcome, ApplyOutcome::Enqueued { .. }),
        "forwarded write should commit on the leader, got {outcome:?}"
    );

    // The entry replicates back to node 2.
    let mut replicated = false;
    for _ in 0..100 {
        if !raft_b.store().priority_lengths().await.is_empty() {
            replicated = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(replicated, "forwarded enqueue did not replicate back to node 2");
}
