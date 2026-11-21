use crate::infrastructure::protocol_handler::HandleRequestError;
use crate::infrastructure::tokio_broker::BrokerJoinError;
use transport::quic;

#[derive(Debug, thiserror::Error)]
pub enum QuicServerError {
    #[error("QUIC server task failed: {0}")]
    Task(#[from] tokio::task::JoinError),
    #[error("broker shutdown failed: {0}")]
    Broker(#[from] BrokerJoinError),
}

#[derive(Debug, thiserror::Error)]
pub(super) enum SessionError {
    #[error("broker is closed")]
    BrokerClosed,
    #[error("broker reply was lost")]
    ReplyLost,
    #[error("reply stream is closed")]
    ReplyStreamClosed,
    #[error("client is not connected")]
    ClientNotConnected,
    #[error("connection failed: {0}")]
    Connection(#[from] quic::ConnectionError),
    #[error("stream read failed: {0}")]
    Read(#[from] quic::ReadFrameError),
    #[error("stream write failed: {0}")]
    Write(#[from] quic::WriteError),
    #[error("frame delivery failed: {0}")]
    SendFrame(#[from] quic::SendFrameError),
    #[error("delivery encoding failed: {0}")]
    Encode(#[from] protocol::EncodeError),
    #[error("request failed: {0}")]
    Request(#[from] HandleRequestError),
}
