mod write_cancellation;

use crate::quic::{ReadFrameError, ReceiveFrameError};
use crate::tests::fixtures::*;
use protocol::DecodeError;

#[tokio::test]
async fn closing_one_connection_preserves_other_connections_on_the_same_endpoints() {
    let host = a_connection_host().build();
    let first = host.connect().await;
    let second = host.connect().await;

    first.close_client().await;
    let received = second.exchange(&an_encoded_delivery()).await;
    host.close().await;

    assert_eq!(received, an_encoded_delivery());
}

#[tokio::test]
async fn dropping_a_connection_clone_preserves_the_connection() {
    let host = a_connection_host().build();
    let exchange = host.connect().await;

    drop(exchange.client.clone());
    let received = exchange.exchange(&an_encoded_delivery()).await;
    host.close().await;

    assert_eq!(received, an_encoded_delivery());
}

#[tokio::test]
async fn a_pending_reliable_receive_allows_a_request_exchange_on_the_same_connection() {
    let host = a_connection_host().build();
    let exchange = host.connect().await;

    let received = exchange
        .exchange_while_waiting_for_delivery(&an_encoded_delivery(), &a_second_encoded_delivery())
        .await;
    host.close().await;

    assert_eq!(
        received,
        (an_encoded_delivery(), a_second_encoded_delivery())
    );
}

#[tokio::test]
async fn request_and_delivery_readers_preserve_the_connection_codec_limit() {
    let maximum = an_encoded_delivery().len();
    let host = a_connection_host()
        .with_maximum_frame_bytes(maximum)
        .build();
    let exchange = host.connect().await;

    let request_error = exchange.reject_oversized_request().await;
    let delivery_error = exchange.reject_oversized_delivery().await;
    host.close().await;

    assert!(matches!(
        request_error,
        ReadFrameError::Decode(error)
            if error == DecodeError::FrameTooLarge { length: FIRST_EXTENDED_FRAME_BYTES, maximum }.into()
    ));
    assert!(matches!(
        delivery_error,
        ReceiveFrameError::Read(ReadFrameError::Decode(error))
            if error == DecodeError::FrameTooLarge { length: FIRST_EXTENDED_FRAME_BYTES, maximum }.into()
    ));
}

#[tokio::test]
async fn response_readers_preserve_the_connection_codec_limit() {
    let maximum = an_encoded_delivery().len();
    let host = a_connection_host()
        .with_maximum_frame_bytes(maximum)
        .build();
    let exchange = host.connect().await;

    let error = exchange.reject_oversized_response().await;
    host.close().await;

    assert!(matches!(
        error,
        ReadFrameError::Decode(error)
            if error == DecodeError::FrameTooLarge { length: FIRST_EXTENDED_FRAME_BYTES, maximum }.into()
    ));
}
mod datagrams;
