use crate::quic::{ConnectionError, RequestExchangeError};
use crate::tests::fixtures::requests::{a_request_exchange, expected_completed_exchange};

#[tokio::test]
async fn a_valid_rejection_keeps_the_channel_usable_with_correlated_request_identifiers() {
    let exchange = a_request_exchange().await;

    let observed = exchange.accept_reject_accept().await;
    exchange.close().await;

    assert_eq!(observed, expected_completed_exchange());
}

#[tokio::test]
async fn cancelling_an_observed_request_closes_the_peer_and_prevents_channel_reuse() {
    let exchange = a_request_exchange().await;

    let observed = exchange.cancel_an_observed_request().await;
    exchange.close().await;

    assert!(matches!(
        observed,
        (
            ConnectionError::ApplicationClosed(_),
            Err(RequestExchangeError::Connection(
                ConnectionError::LocallyClosed
            ))
        )
    ));
}
