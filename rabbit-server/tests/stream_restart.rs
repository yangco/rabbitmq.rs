//! Stream restart recovery: a stream's data survives a broker restart via the
//! disk-backed StreamStore + recovery's <data>/stream/<name>/ dir scan.
//!
//! Mirror of quorum_restart.rs: session 1 creates + publishes, session 2
//! recovers and the stream + its records are still there.

use bytes::Bytes;
use rabbit_server::broker::Broker;
use rabbit_server::recovery::recover;
use rabbit_server::storage::DataDir;
use std::time::Duration;

#[tokio::test]
async fn stream_survives_broker_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = DataDir::new(tmp.path().to_path_buf());

    // --- Session 1: create the stream + publish one message. ---
    let broker = Broker::shared_with_data(data_dir.clone()).unwrap();
    let registry = broker.read().unwrap().stream_registry.clone();
    rabbit_server::stream::ensure_stream("test_stream", &broker, &registry).await;

    // Wait for leader + config.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let raft = registry.read().await.get("test_stream").cloned().expect("stream spawned");
    let _ = raft
        .submit(rabbit_stream::StreamCommand::Append {
            publisher: 1,
            publishing_id: 1,
            body: Bytes::from_static(b"hello"),
            properties: Bytes::new(), filter_values: Default::default(),
        })
        .await
        .expect("Append");
    // Wait for persist.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(raft.store().next_offset().await, 2);
    drop(broker);

    // --- Session 2: recover. Recovery scans <data>/stream/ and reopens. ---
    let broker2 = recover(data_dir).await.unwrap();
    let registry2 = broker2.read().unwrap().stream_registry.clone();
    // Wait for the reconciliation/recovery to reopen the stream.
    let mut reopened = None;
    for _ in 0..100 {
        reopened = registry2.read().await.get("test_stream").cloned();
        if reopened.is_some() { break; }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let raft2 = reopened.expect("stream reopened on recovery");
    // The published record survived.
    assert_eq!(raft2.store().next_offset().await, 2, "stream data must survive restart");
    let records = raft2.store().read_from(1, 10).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].body.as_ref(), b"hello");
}
