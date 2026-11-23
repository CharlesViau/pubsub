#[path = "fixtures/quic_server.rs"]
mod fixtures;

use crate::QuicServerError;
use broker::BrokerJoinError;
use fixtures::*;

#[tokio::test]
async fn wait_returns_the_completed_broker_with_its_registered_topics() {
    let mut server = a_completed_server();

    let mut broker = within_timeout(server.wait()).await.unwrap();
    let publication = broker.publish(a_message());
    drop(server);

    assert!(publication.is_ok());
}

#[tokio::test]
async fn wait_reports_a_panicked_server_task() {
    let mut server = a_panicked_server();

    let result = within_timeout(server.wait()).await;
    drop(server);

    assert!(matches!(result, Err(QuicServerError::Task(error)) if error.is_panic()));
}

#[tokio::test]
async fn a_panicked_broker_is_reported_and_closes_admission_before_server_drop() {
    let mut server = a_server_with_a_panicked_broker();

    let result = within_timeout(server.wait()).await;
    let admission_closed = accepts_no_more_connections(&server).await;
    drop(server);

    assert!(matches!(
        result,
        Err(QuicServerError::Broker(BrokerJoinError::Task(error))) if error.is_panic()
    ));
    assert!(admission_closed);
}

#[tokio::test]
async fn shutdown_reports_a_panicked_server_task() {
    let server = a_panicked_server();

    let result = within_timeout(server.shutdown()).await;

    assert!(matches!(result, Err(QuicServerError::Task(error)) if error.is_panic()));
}

#[tokio::test]
async fn waiting_again_reports_that_the_server_was_already_joined() {
    let mut server = a_completed_server();
    within_timeout(server.wait()).await.unwrap();

    let result = within_timeout(server.wait()).await;
    drop(server);

    assert!(matches!(result, Err(QuicServerError::AlreadyJoined)));
}

#[tokio::test]
async fn shutdown_after_wait_reports_that_the_server_was_already_joined() {
    let mut server = a_completed_server();
    within_timeout(server.wait()).await.unwrap();

    let result = within_timeout(server.shutdown()).await;

    assert!(matches!(result, Err(QuicServerError::AlreadyJoined)));
}
