#[path = "fixtures/observation.rs"]
mod fixtures;

use fixtures::*;
use std::io;

#[tokio::test]
async fn a_second_snapshot_retains_the_connections_captured_by_the_first() {
    let mut server = an_observation_server().await;
    let before = server.snapshot().await.unwrap();
    server.add_acknowledged_client().await;

    let after = server.snapshot().await.unwrap();
    server.shutdown().await.unwrap();

    assert_eq!(
        [before.counters.connections, after.counters.connections],
        [INITIAL_CONNECTIONS; 2],
    );
}

#[tokio::test]
async fn a_second_snapshot_retains_the_elapsed_interval_since_the_first() {
    let mut server = an_observation_server().await;
    let before = server.snapshot().await.unwrap();
    tokio::time::sleep(OBSERVATION_INTERVAL).await;

    let after = server.snapshot().await.unwrap();
    server.shutdown().await.unwrap();

    assert!(
        after
            .elapsed
            .checked_sub(before.elapsed)
            .is_some_and(|elapsed| elapsed >= OBSERVATION_INTERVAL)
    );
}

#[tokio::test]
async fn a_third_snapshot_reports_that_both_samples_have_already_been_taken() {
    let mut server = an_observation_server().await;
    server.snapshot().await.unwrap();
    server.snapshot().await.unwrap();

    let result = server.snapshot().await;
    server.shutdown().await.unwrap();

    let error = result.unwrap_err().downcast::<io::Error>().unwrap();
    assert_eq!(
        (error.kind(), error.to_string()),
        (
            io::ErrorKind::InvalidData,
            SNAPSHOT_LIMIT_MESSAGE.to_owned()
        )
    );
}

#[tokio::test]
async fn shutdown_succeeds_after_only_one_snapshot() {
    let mut server = an_observation_server().await;
    server.snapshot().await.unwrap();

    let result = server.shutdown().await;

    assert!(result.is_ok());
}
