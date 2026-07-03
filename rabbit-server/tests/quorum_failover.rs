//! 3-node quorum-queue failover test (Task 6.1).
//!
//! Validates the core multi-node invariant at the raft + SM level: a message
//! checked out (delivered, unacked) on the leader survives the leader's death,
//! because both the `Deliver` and the membership entries are raft-replicated.
//! After the leader is killed, the remaining majority elects a new leader,
//! whose `Failover` requeues the checked-out message so it can be redelivered.
//!
//! This test drives the per-quorum raft group directly (not the full AMQP
//! actor), so it focuses on the replication + failover mechanism — the novel
//! risk. The single-node actor path is covered by `quorum_priority`; the
//! multi-node transport by `quorum_replication`.

use bytes::Bytes;
use rabbit_quorum_queue::storage::Node;
use rabbit_quorum_queue::types::{Msg, QueueConfig};
use rabbit_quorum_queue::{ApplyOutcome, QuorumCommand, QuorumRaft};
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

/// Wait until `raft`'s current leader is `Some(id)`, up to `secs` seconds.
async fn wait_for_leader(raft: &QuorumRaft, secs: u64) -> Option<u64> {
    for _ in 0..(secs * 20) {
        if let Some(id) = raft.raft().metrics().borrow().current_leader {
            return Some(id);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    None
}

#[tokio::test]
async fn three_node_quorum_survives_leader_kill() {
    let _ = tracing_subscriber::fmt()
        .with_target(false)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();

    let pa = free_addr();
    let pb = free_addr();
    let pc = free_addr();
    let queue = "cq".to_string();

    // Three nodes; each runs a unified node-RPC server + its own registry.
    let mut members: BTreeMap<u64, Node> = BTreeMap::new();
    members.insert(1, Node { addr: pa.clone() });
    members.insert(2, Node { addr: pb.clone() });
    members.insert(3, Node { addr: pc.clone() });

    // Node 1: seed the {1,2,3} group.
    let raft_a = QuorumRaft::bootstrap_group(1, members.clone(), QuorumFactory { queue: queue.clone() })
        .await
        .expect("bootstrap_group A");
    let reg_a = new_quorum_registry();
    reg_a.write().await.insert(queue.clone(), raft_a.raft().clone());
    {
        let pa = pa.clone();
        let reg = reg_a.clone();
        tokio::spawn(async move { serve_node_rpc(&pa, None, reg, new_stream_registry()).await; });
    }

    // Nodes 2 & 3: join (no initialize).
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

    let raft_c = QuorumRaft::join_group(3, QuorumFactory { queue: queue.clone() })
        .await
        .expect("join_group C");
    let reg_c = new_quorum_registry();
    reg_c.write().await.insert(queue.clone(), raft_c.raft().clone());
    {
        let pc = pc.clone();
        let reg = reg_c.clone();
        tokio::spawn(async move { serve_node_rpc(&pc, None, reg, new_stream_registry()).await; });
    }

    // Wait for node 1 to lead the 3-member group.
    let leader = wait_for_leader(&raft_a, 10).await;
    assert_eq!(leader, Some(1), "node 1 should lead the quorum group");

    // Enqueue + check out a message on the leader (delivered, unacked).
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
    raft_a
        .submit(QuorumCommand::Checkout { consumer: 1, credit: 10 })
        .await
        .expect("Checkout");
    let delivered = raft_a
        .submit(QuorumCommand::Deliver { consumer: 1 })
        .await
        .expect("Deliver");
    let delivered_msg_id = match delivered {
        ApplyOutcome::Delivered { msg_id, .. } => msg_id,
        other => panic!("expected Delivered, got {other:?}"),
    };
    // The message left the buckets (now checked out) on the leader.
    assert!(
        raft_a.store().priority_lengths().await.is_empty(),
        "msg should be checked out, not in buckets"
    );

    // === Kill node 1: remove its raft from the registry + drop the handle so
    // openraft shuts it down. Inbound RPCs to node 1 now error (Unreachable),
    // so the remaining majority {2,3} elects a new leader. ===
    drop(raft_a);
    reg_a.write().await.remove(&queue);

    // A survivor becomes leader of {2,3}.
    let mut new_leader_id: Option<u64> = None;
    for _ in 0..(15 * 20) {
        if matches!(raft_b.raft().metrics().borrow().current_leader, Some(2)) {
            new_leader_id = Some(2);
            break;
        }
        if matches!(raft_c.raft().metrics().borrow().current_leader, Some(3)) {
            new_leader_id = Some(3);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let new_leader_id = new_leader_id.expect("no survivor elected a new leader within 15s");
    let new_leader: &QuorumRaft = match new_leader_id {
        2 => &raft_b,
        _ => &raft_c,
    };

    // Failover: requeue the (replicated) checked-out message without bumping
    // delivery_count. (The actor's `failover_watch` does this automatically on
    // leader-gain; here we submit it directly to test the SM command.)
    new_leader.submit(QuorumCommand::Failover).await.expect("Failover");

    // The requeued message is now redeliverable on the new leader. Deliver
    // again: the consumer (Checkout replicated) is eligible, and the msg is
    // back in the buckets.
    let outcome = new_leader.submit(QuorumCommand::Deliver { consumer: 1 }).await.expect("Deliver");
    match outcome {
        ApplyOutcome::Delivered { msg_id, redelivered, .. } => {
            assert_eq!(msg_id, delivered_msg_id, "redelivered the same message id");
            // delivery_count was NOT bumped (Failover path), so the very first
            // failover redelivery is redelivered=false per the plan's
            // "never really attempted" semantics (§6.2).
            assert!(!redelivered, "first-failover redelivery must not set redelivered");
        }
        other => panic!("expected Delivered after failover, got {other:?}"),
    }
}
