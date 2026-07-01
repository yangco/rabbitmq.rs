//! Queue-declaration replication: a DeclareQueue submitted on one node's
//! metadata raft replicates the queue (and its `queue_type`) to a peer's
//! applied state machine. This is the substrate that lets every node spawn
//! the right local actor via reconciliation.

use rabbit_cluster::{
    create_joining_node, create_single_node, network::serve_cluster_rpc, MemStore, MetaRequest,
};
use std::time::Duration;

fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    addr.to_string()
}

async fn await_queue_type_on(store: &MemStore, name: &str, want: &str) -> bool {
    for _ in 0..100 {
        if store.get_queue_types().await.get(name).map(|s| s.as_str()) == Some(want) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

#[tokio::test]
async fn declare_queue_replicates_type_to_peer() {
    let p1 = free_addr();
    let p2 = free_addr();

    let (r1, _s1) = create_single_node(1, p1.clone()).await.unwrap();
    let bind1 = p1.clone();
    let r1_server = r1.clone();
    tokio::spawn(async move { serve_cluster_rpc(&bind1, r1_server).await; });

    let (r2, s2) = create_joining_node(2, p2.clone()).await.unwrap();
    let bind2 = p2.clone();
    let r2_server = r2.clone();
    tokio::spawn(async move { serve_cluster_rpc(&bind2, r2_server).await; });

    r1.add_learner(2, openraft::BasicNode { addr: p2.clone() }, true).await.unwrap();
    r1.change_membership(vec![1, 2], true).await.unwrap();

    // Declare a quorum queue on node 1.
    r1.client_write(MetaRequest::DeclareQueue {
        name: "cq".into(),
        durable: true,
        exclusive: false,
        auto_delete: false,
        primary_node: 1,
        queue_type: "quorum".into(),
    })
    .await
    .unwrap();

    // Node 2 must see the queue + its type.
    assert!(
        await_queue_type_on(&s2, "cq", "quorum").await,
        "DeclareQueue did not replicate the queue_type to node 2"
    );
    assert!(
        s2.get_meta().await.queues.contains_key("cq"),
        "DeclareQueue did not replicate the queue entry to node 2"
    );
}
