use crate::quic::{ReadError, ReadExactError, WriteError};
use crate::tests::fixtures::*;

#[tokio::test]
async fn cancelling_a_partial_write_resets_the_stream_and_prevents_reuse() {
    let frame = an_encoded_delivery();
    let mut exchange = a_framed_write_exchange().await;

    let prefix = exchange.cancel_after_first_received_byte(&frame).await;
    let (reused, received) = exchange.write_frame(&a_second_encoded_delivery()).await;
    let finished = exchange.stream.finish();
    exchange.close().await;

    assert_eq!(prefix, frame[..INITIAL_FRAGMENT_BYTES]);
    assert!(matches!(
        (reused, received, finished),
        (
            Err(WriteError::ClosedStream),
            Err(ReadExactError::ReadError(ReadError::Reset(_))),
            Err(_)
        )
    ));
}

#[tokio::test]
async fn completed_writes_leave_the_same_framed_stream_usable() {
    let frames = [an_encoded_delivery(), a_second_encoded_delivery()];
    let mut exchange = a_framed_write_exchange().await;

    let (first_written, first_received) = exchange.write_frame(&frames[0]).await;
    let (second_written, second_received) = exchange.write_frame(&frames[1]).await;
    let finished = exchange.stream.finish();
    exchange.close().await;

    assert!(first_written.is_ok() && second_written.is_ok() && finished.is_ok());
    assert_eq!([first_received.unwrap(), second_received.unwrap()], frames);
}
