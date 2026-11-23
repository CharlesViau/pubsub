use super::QuicServerConfigError;
use crate::request_handler::HandleRequestError;
use broker::{BrokerJoinError, BrokerRequestError};
use communication::quic;
use tokio::sync::mpsc::error::SendError;

#[derive(Debug, thiserror::Error)]
pub enum QuicServerError {
    #[error("invalid QUIC service configuration: {0}")]
    Configuration(#[from] QuicServerConfigError),
    #[error("QUIC transport settings must have one strong owner when binding the server")]
    SharedTransportConfiguration,
    #[error("binding the QUIC server failed: {0}")]
    Bind(#[from] std::io::Error),
    #[error("QUIC server task has already been joined")]
    AlreadyJoined,
    #[error("QUIC server task failed: {0}")]
    Task(#[from] tokio::task::JoinError),
    #[error("broker task failed: {0}")]
    Broker(#[from] BrokerJoinError),
    #[error("broker is closed")]
    BrokerClosed,
    #[error("broker reply was lost")]
    ReplyLost,
}

impl<C> From<BrokerRequestError<SendError<C>>> for QuicServerError {
    fn from(error: BrokerRequestError<SendError<C>>) -> Self {
        match error {
            BrokerRequestError::NotAdmitted(_) => Self::BrokerClosed,
            BrokerRequestError::OutcomeUnknown => Self::ReplyLost,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum ClientError {
    #[error("client is already connected")]
    ClientAlreadyConnected,
    #[error("player authentication failed")]
    AuthenticationFailed,
    #[error("player authentication expired")]
    AuthenticationExpired,
    #[error("the authentication request stream ended")]
    AuthenticationStreamClosed,
    #[error("no authentication attempt is awaiting a response")]
    AuthenticationNotPending,
    #[error("authentication frame decoding failed: {0}")]
    Decode(#[from] communication::MessageDecodeError),
    #[error("delivery batch failed: {0}")]
    DeliveryBatch(#[from] broker::DeliveryBatchError),
    #[error("the first request did not arrive before its deadline")]
    FirstRequestTimedOut,
    #[error("the request frame did not complete before its deadline")]
    FrameCompletionTimedOut,
    #[error("broker is closed")]
    BrokerClosed,
    #[error("broker reply was lost")]
    ReplyLost,
    #[error("the delivery task stopped before the connection ended")]
    DeliveryTaskStopped,
    #[error("reply stream is closed")]
    ReplyStreamClosed,
    #[error("connection failed: {0}")]
    Connection(#[from] quic::ConnectionError),
    #[error("stream read failed: {0}")]
    Read(#[from] quic::ReadFrameError),
    #[error("stream write failed: {0}")]
    Write(#[from] quic::WriteError),
    #[error("frame delivery failed: {0}")]
    SendFrame(#[from] quic::SendFrameError),
    #[error("delivery encoding failed: {0}")]
    Encode(#[from] communication::MessageEncodeError),
    #[error("request failed: {0}")]
    Request(#[from] HandleRequestError),
}

impl From<quic::RequestStreamError> for ClientError {
    fn from(error: quic::RequestStreamError) -> Self {
        match error {
            quic::RequestStreamError::Connection(source) => Self::Connection(source),
            quic::RequestStreamError::Read(source) => Self::Read(source),
            quic::RequestStreamError::Write(source) => Self::Write(source),
            quic::RequestStreamError::Decode(source) => Self::Decode(source),
            quic::RequestStreamError::Encode(source) => Self::Encode(source),
            quic::RequestStreamError::FirstRequestTimedOut => Self::FirstRequestTimedOut,
            quic::RequestStreamError::FrameCompletionTimedOut => Self::FrameCompletionTimedOut,
            quic::RequestStreamError::Closed => Self::AuthenticationStreamClosed,
            quic::RequestStreamError::ReplyStreamClosed => Self::ReplyStreamClosed,
            quic::RequestStreamError::AuthenticationNotPending => Self::AuthenticationNotPending,
        }
    }
}

impl From<quic::ServeRequestsError<HandleRequestError>> for ClientError {
    fn from(error: quic::ServeRequestsError<HandleRequestError>) -> Self {
        match error {
            quic::ServeRequestsError::Stream(source) => source.into(),
            quic::ServeRequestsError::Handler(source) => Self::Request(source),
        }
    }
}

impl From<quic::ServePublicationsError<HandleRequestError>> for ClientError {
    fn from(error: quic::ServePublicationsError<HandleRequestError>) -> Self {
        match error {
            quic::ServePublicationsError::Connection(source) => Self::Connection(source),
            quic::ServePublicationsError::Handler(source) => Self::Request(source),
        }
    }
}

impl<C> From<BrokerRequestError<SendError<C>>> for ClientError {
    fn from(error: BrokerRequestError<SendError<C>>) -> Self {
        match error {
            BrokerRequestError::NotAdmitted(_) => Self::BrokerClosed,
            BrokerRequestError::OutcomeUnknown => Self::ReplyLost,
        }
    }
}
