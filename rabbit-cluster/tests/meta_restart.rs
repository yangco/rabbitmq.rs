//! Metadata raft survives restart: a MemStore reopened from disk replays its
//! log and rebuilds the applied metadata, so queue declarations (and their
//! types) made before the restart are still present on the next boot.

use rabbit_cluster::{network::serve_cluster_rpc, MetaRequest};
use std::path::PathBuf;
use std::time::Duration;

fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    addr.to_string()
}

#[tokio::test]
async fn metadata_raft_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let meta_dir: PathBuf = dir.path().join("cluster");
    let p1 = free_addr();

    // --- Session 1: boot, declare a quorum queue, shut down. ---
    let (r1, _s1) = rabbit_cluster::create_single_node_with(
        1,
        p1.clone(),
        rabbit_cluster::ClusterTransport::new(),
        Some(meta_dir.clone()),
    )
    .await
    .unwrap();
    let bind1 = p1.clone();
    let r1_server = r1.clone();
    tokio::spawn(async move { serve_cluster_rpc(&bind1, r1_server).await; });
    // Wait for leadership.
    for _ in 0..100 {
        if r1.metrics().borrow().current_leader.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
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
    // Let it persist (append + commit write through to store.json).
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(r1);

    // --- Session 2: reopen from the same dir; the declaration must survive. ---
    let (r2, s2) = rabbit_cluster::create_single_node_with(
        1,
        free_addr(),
        rabbit_cluster::ClusterTransport::new(),
        Some(meta_dir),
    )
    .await
    .unwrap();
    // The reopened SM rebuilt by replaying the log: "cq" is type "quorum".
    assert_eq!(
        s2.get_queue_types().await.get("cq").map(|s| s.as_str()),
        Some("quorum"),
        "metadata raft did not survive restart (queue_types)"
    );
    assert!(
        s2.get_meta().await.queues.contains_key("cq"),
        "metadata raft did not survive restart (queues)"
    );
    let _ = r2; // keep alive
}
