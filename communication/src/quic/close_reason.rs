use super::{ConnectionError, ReadError, ReadFrameError, WriteError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseReason {
    AuthenticationExpired,
    ResynchronizationRequired,
    /// A service asked the relay to disconnect this client.
    DisconnectedByService,
}

impl CloseReason {
    pub fn from_read_error(error: &ReadFrameError) -> Option<Self> {
        match error {
            ReadFrameError::Read(ReadError::ConnectionLost(connection)) => {
                Self::from_connection_error(connection)
            }
            _ => None,
        }
    }

    pub fn from_write_error(error: &WriteError) -> Option<Self> {
        match error {
            WriteError::ConnectionLost(connection) => Self::from_connection_error(connection),
            _ => None,
        }
    }

    pub fn from_connection_error(error: &ConnectionError) -> Option<Self> {
        let ConnectionError::ApplicationClosed(close) = error else {
            return None;
        };
        match close.error_code.into_inner() {
            code if code == u64::from(protocol::AUTHENTICATION_EXPIRED_CODE) => {
                Some(Self::AuthenticationExpired)
            }
            code if code == u64::from(protocol::RESYNCHRONIZATION_REQUIRED_CODE) => {
                Some(Self::ResynchronizationRequired)
            }
            code if code == u64::from(protocol::DISCONNECTED_BY_SERVICE_CODE) => {
                Some(Self::DisconnectedByService)
            }
            _ => None,
        }
    }

    pub(super) fn code(self) -> u32 {
        match self {
            Self::AuthenticationExpired => protocol::AUTHENTICATION_EXPIRED_CODE,
            Self::ResynchronizationRequired => protocol::RESYNCHRONIZATION_REQUIRED_CODE,
            Self::DisconnectedByService => protocol::DISCONNECTED_BY_SERVICE_CODE,
        }
    }

    pub(super) fn description(self) -> &'static [u8] {
        match self {
            Self::AuthenticationExpired => b"authentication expired",
            Self::ResynchronizationRequired => {
                b"reliable delivery lost; resynchronization required"
            }
            Self::DisconnectedByService => b"disconnected by a service",
        }
    }
}
