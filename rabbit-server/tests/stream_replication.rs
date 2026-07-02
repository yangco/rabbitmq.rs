//! 2-node stream replication via the unified node-RPC transport.
//!
//! Mirror of `quorum_replication.rs` for the stream type: node A seeds a {A,B}
//! stream raft group, node B joins; an `Append` on A (leader) replicates to B's
//! applied SM. Validates the `NodeRpc::Stream` transport path end-to-end.

use bytes::Bytes;
use rabbit_stream::storage::Node;
use rabbit_stream::{StreamCommand, StreamRaft};
use rabbit_server::node_rpc::{new_quorum_registry, new_stream_registry, serve_node_rpc, StreamFactory};
use std::collections::BTreeMap;
use std::time::Duration;

fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    addr.to_string()
}

#[tokio::test]
async fn two_nodes_replicate_stream_append() {
    let _ = tracing_subscriber::fmt()
        .with_target(false)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
    let pa = free_addr();
    let pb = free_addr();
    let stream = "s".to_string();

    let mut members: BTreeMap<u64, Node> = BTreeMap::new();
    members.insert(1, Node { addr: pa.clone() });
    members.insert(2, Node { addr: pb.clone() });

    // Node A: seed.
    let raft_a = StreamRaft::bootstrap_group(1, members, StreamFactory { stream: stream.clone() })
        .await
        .expect("bootstrap_group A");
    let reg_a = new_stream_registry();
    reg_a.write().await.insert(stream.clone(), raft_a.clone());
    {
        let pa = pa.clone();
        let reg = reg_a.clone();
        tokio::spawn(async move {
            serve_node_rpc(&pa, None, new_quorum_registry(), reg).await;
        });
    }

    // Node B: join.
    let raft_b = StreamRaft::join_group(2, StreamFactory { stream: stream.clone() })
        .await
        .expect("join_group B");
    let reg_b = new_stream_registry();
    reg_b.write().await.insert(stream.clone(), raft_b.clone());
    {
        let pb = pb.clone();
        let reg = reg_b.clone();
        tokio::spawn(async move {
            serve_node_rpc(&pb, None, new_quorum_registry(), reg).await;
        });
    }

    // Wait for A to lead.
    let mut leader = false;
    for _ in 0..100 {
        if raft_a.raft().metrics().borrow().current_leader == Some(1) {
            leader = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(leader, "node A did not become leader of the stream group");

    // Append on A.
    let outcome = raft_a
        .submit(StreamCommand::Append {
            publisher: 1,
            publishing_id: 1,
            body: Bytes::from_static(b"hello"),
            properties: Bytes::new(), filter_values: Default::default(),
        })
        .await
        .expect("Append");
    assert!(matches!(outcome, rabbit_stream::ApplyOutcome::Appended { offset: 1 }));

    // Replicates to B's store.
    let mut replicated = false;
    for _ in 0..100 {
        if raft_b.store().next_offset().await == 2 {
            replicated = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(replicated, "stream Append did not replicate to node B");
    let records = raft_b.store().read_from(1, 10).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].body.as_ref(), b"hello");
}
