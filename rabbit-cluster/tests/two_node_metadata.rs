//! Verify the real `ClusterTransport` carries Raft RPCs between two nodes.
//!
//! 对位: openraft `raft-kv-memstore` dynamic-membership example. A seed node
//! initializes a single-member cluster; a joining node is started WITHOUT
//! `initialize` so the seed can add it as a learner and then promote it to a
//! voter. A metadata write on the leader must replicate to the joiner's applied
//! state machine.

use rabbit_cluster::{
    create_joining_node, create_single_node, network::serve_cluster_rpc, MemStore, MetaRequest,
};
use std::time::Duration;

/// Grab a free localhost port (TOCTOU race accepted for test isolation).
fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    addr.to_string()
}

/// Poll a node's applied metadata until `exchange` appears, or time out (5s).
async fn await_exchange_on(store: &MemStore, name: &str) -> bool {
    for _ in 0..100 {
        if store.get_meta().await.exchanges.contains_key(name) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

#[tokio::test]
async fn two_nodes_replicate_metadata() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_target(false)
        .try_init();
    let p1 = free_addr();
    let p2 = free_addr();

    // Node 1: seed — single-member cluster, self-elects leader.
    let (r1, _s1) = create_single_node(1, p1.clone()).await.unwrap();
    let bind1 = p1.clone();
    let r1_server = r1.clone();
    tokio::spawn(async move { serve_cluster_rpc(&bind1, r1_server).await; });

    // Node 2: joining node — created but NOT initialized; node 1 adds it.
    let (r2, s2) = create_joining_node(2, p2.clone()).await.unwrap();
    let bind2 = p2.clone();
    let r2_server = r2.clone();
    tokio::spawn(async move { serve_cluster_rpc(&bind2, r2_server).await; });

    // Node 1 (leader) adds node 2 as a learner, then promotes it to a voter.
    r1.add_learner(2, openraft::BasicNode { addr: p2.clone() }, true)
        .await
        .expect("add_learner");
    r1.change_membership(vec![1, 2], true)
        .await
        .expect("change_membership");

    // Write on the leader (node 1).
    r1.client_write(MetaRequest::DeclareExchange {
        name: "ex1".into(),
        exchange_type: "direct".into(),
        durable: true,
    })
    .await
    .expect("client_write");

    // Node 2's applied state machine must see ex1.
    let replicated = await_exchange_on(&s2, "ex1").await;
    assert!(
        replicated,
        "metadata did not replicate to node 2 via the real ClusterTransport"
    );
}
