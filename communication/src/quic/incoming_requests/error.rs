use super::super::{ConnectionError, ReadFrameError, WriteError};
use crate::{MessageDecodeError, MessageEncodeError};

#[derive(Debug, thiserror::Error)]
pub enum RequestStreamError {
    #[error("no authentication request is waiting for a reply")]
    AuthenticationNotPending,
    #[error("connection failed: {0}")]
    Connection(#[from] ConnectionError),
    #[error("stream read failed: {0}")]
    Read(#[from] ReadFrameError),
    #[error("stream write failed: {0}")]
    Write(#[from] WriteError),
    #[error("request frame decoding failed: {0}")]
    Decode(#[from] MessageDecodeError),
    #[error("response encoding failed: {0}")]
    Encode(#[from] MessageEncodeError),
    #[error("the first request did not arrive before its deadline")]
    FirstRequestTimedOut,
    #[error("the request frame did not complete before its deadline")]
    FrameCompletionTimedOut,
    #[error("the request stream ended")]
    Closed,
    #[error("reply stream is closed")]
    ReplyStreamClosed,
}

#[derive(Debug, thiserror::Error)]
pub enum ServeRequestsError<HandlerError> {
    #[error(transparent)]
    Stream(#[from] RequestStreamError),
    #[error("handling the request failed: {0}")]
    Handler(HandlerError),
}
