use crate::fixtures::scripted_server::{UNKNOWN_CLOSE_CODE, a_scripted_server};
use communication::quic::{ConnectionError, ReadError, ReadFrameError, WriteError};
use communication::{ReceiveError, RequestError};

#[tokio::test]
async fn a_resynchronization_close_during_writing_becomes_a_typed_request_error() {
    let server = a_scripted_server().build();
    let closed = server
        .remote_close_error(protocol::RESYNCHRONIZATION_REQUIRED_CODE)
        .await;

    let error = RequestError::from(WriteError::ConnectionLost(closed));
    server.shutdown().await;

    assert!(matches!(error, RequestError::ResynchronizationRequired));
}

#[tokio::test]
async fn an_unknown_close_during_writing_preserves_the_write_error() {
    let server = a_scripted_server().build();
    let closed = server.remote_close_error(UNKNOWN_CLOSE_CODE).await;

    let error = RequestError::from(WriteError::ConnectionLost(closed));
    server.shutdown().await;

    assert!(matches!(error,
        RequestError::Write(WriteError::ConnectionLost(ConnectionError::ApplicationClosed(close)))
        if close.error_code == UNKNOWN_CLOSE_CODE.into()
    ));
}

#[tokio::test]
async fn an_unknown_close_during_reading_preserves_the_read_error() {
    let server = a_scripted_server().build();
    let closed = server.remote_close_error(UNKNOWN_CLOSE_CODE).await;

    let error = ReceiveError::from(ReadFrameError::Read(ReadError::ConnectionLost(closed)));
    server.shutdown().await;

    assert!(matches!(error,
        ReceiveError::Read(ReadFrameError::Read(ReadError::ConnectionLost(ConnectionError::ApplicationClosed(close))))
        if close.error_code == UNKNOWN_CLOSE_CODE.into()
    ));
}
