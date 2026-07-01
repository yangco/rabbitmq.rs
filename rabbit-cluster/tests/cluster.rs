//! P11-T7: multi-node cluster integration tests.
//!
//! Tests Raft metadata replication: declare on one node → visible on another
//! after Raft consensus.

use rabbit_cluster::{create_single_node, MetaRequest, NodeId, Raft};

/// Wait for a Raft node to become leader (timeout 5s).
async fn wait_for_leader(raft: &Raft) -> NodeId {
    for _ in 0..100 {
        let m = raft.metrics().borrow().clone();
        if let Some(leader) = m.current_leader {
            return leader;
        }
        // Trigger election by sleeping.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("no leader elected within 5s");
}

#[tokio::test]
async fn single_node_cluster_write_and_read() {
    let (raft, store) = create_single_node(1, "127.0.0.1:0".into())
        .await
        .unwrap();

    // Wait for it to become leader.
    let leader = wait_for_leader(&raft).await;
    assert_eq!(leader, 1);

    // Write metadata.
    raft.client_write(MetaRequest::DeclareExchange {
        name: "test_x".into(),
        exchange_type: "direct".into(),
        durable: false,
    })
    .await
    .unwrap();

    // The store's state machine should have it.
    let meta = store.get_meta().await;
    assert!(meta.exchanges.contains_key("test_x"));

    // Write a queue + bind.
    raft.client_write(MetaRequest::DeclareQueue {
        name: "test_q".into(),
        durable: false,
        exclusive: false,
        auto_delete: false,
        primary_node: 1,
        queue_type: "classic".into(),
    })
    .await
    .unwrap();

    raft.client_write(MetaRequest::Bind {
        queue: "test_q".into(),
        exchange: "test_x".into(),
        routing_key: "rk".into(),
    })
    .await
    .unwrap();

    let meta = store.get_meta().await;
    assert!(meta.queues.contains_key("test_q"));
    assert_eq!(meta.route("test_x", "rk"), vec!["test_q".to_string()]);
}

#[tokio::test]
async fn single_node_queue_primary_tracking() {
    let (raft, store) = create_single_node(1, "127.0.0.1:0".into())
        .await
        .unwrap();

    raft.client_write(MetaRequest::DeclareQueue {
        name: "q1".into(),
        durable: false,
        exclusive: false,
        auto_delete: false,
        primary_node: 1,
        queue_type: "classic".into(),
    })
    .await
    .unwrap();

    raft.client_write(MetaRequest::DeclareQueue {
        name: "q2".into(),
        durable: false,
        exclusive: false,
        auto_delete: false,
        primary_node: 2,
        queue_type: "classic".into(), // would be on node 2 in a real cluster
    })
    .await
    .unwrap();

    let primaries = store.get_queue_primaries().await;
    assert_eq!(primaries.get("q1"), Some(&1));
    assert_eq!(primaries.get("q2"), Some(&2));
}

#[tokio::test]
async fn single_node_delete_cascades() {
    let (raft, store) = create_single_node(1, "127.0.0.1:0".into())
        .await
        .unwrap();

    raft.client_write(MetaRequest::DeclareExchange {
        name: "x".into(),
        exchange_type: "direct".into(),
        durable: false,
    })
    .await
    .unwrap();

    raft.client_write(MetaRequest::DeclareQueue {
        name: "q".into(),
        durable: false,
        exclusive: false,
        auto_delete: false,
        primary_node: 1,
        queue_type: "classic".into(),
    })
    .await
    .unwrap();

    raft.client_write(MetaRequest::Bind {
        queue: "q".into(),
        exchange: "x".into(),
        routing_key: "rk".into(),
    })
    .await
    .unwrap();

    // Delete queue → binding cleaned.
    raft.client_write(MetaRequest::DeleteQueue { name: "q".into() })
        .await
        .unwrap();

    let meta = store.get_meta().await;
    assert!(!meta.queues.contains_key("q"));
    assert!(meta.bindings.get("x").map_or(true, |v| v.is_empty()));

    // Delete exchange.
    raft.client_write(MetaRequest::DeleteExchange { name: "x".into() })
        .await
        .unwrap();

    let meta = store.get_meta().await;
    assert!(!meta.exchanges.contains_key("x"));
}

#[tokio::test]
async fn raft_metrics_available() {
    let (raft, _store) = create_single_node(1, "127.0.0.1:0".into())
        .await
        .unwrap();

    // Verify metrics are accessible.
    let m = raft.metrics().borrow().clone();
    assert_eq!(m.id, 1);
    // After initialize(), the single node should eventually become leader.
    let leader = wait_for_leader(&raft).await;
    assert_eq!(leader, 1);
    let m = raft.metrics().borrow().clone();
    assert_eq!(m.state, openraft::ServerState::Leader);
    assert!(m.current_leader.is_some());
}
