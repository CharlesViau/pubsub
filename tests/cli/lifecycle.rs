use super::fixtures::*;
use crate::cli::{ServerError, serve_until};
use std::future::ready;
use std::io;
use std::time::Duration;

#[tokio::test]
async fn a_shutdown_signal_stops_the_server_and_closes_connected_clients() {
    let (server, mut client) = a_connected_server().await;

    let (stopped, received) = complete(async {
        tokio::join!(
            serve_until(server, ready(Ok(())), SHUTDOWN_TIMEOUT),
            client.receive()
        )
    })
    .await;

    assert!(stopped.is_ok());
    assert!(received.is_err());
}

#[tokio::test]
async fn a_signal_failure_still_closes_connected_clients() {
    let (server, mut client) = a_connected_server().await;
    let signal = ready(Err(io::Error::other("signal registration failed")));

    let (stopped, received) = complete(async {
        tokio::join!(
            serve_until(server, signal, SHUTDOWN_TIMEOUT),
            client.receive()
        )
    })
    .await;

    assert!(matches!(stopped, Err(ServerError::Signal(_))));
    assert!(received.is_err());
}

#[tokio::test]
async fn an_expired_shutdown_deadline_returns_a_failure() {
    let (server, client) = a_connected_server().await;

    let stopped = complete(serve_until(server, ready(Ok(())), Duration::ZERO)).await;
    client.close().await.unwrap();

    assert!(matches!(
        stopped,
        Err(ServerError::ShutdownTimedOut(Duration::ZERO))
    ));
}
