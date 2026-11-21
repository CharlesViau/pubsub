use crate::domain::client::ClientId;
use std::fmt;

#[derive(Debug, PartialEq, Eq)]
pub struct ClientNotConnected(pub ClientId);

impl fmt::Display for ClientNotConnected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "client {} is not connected", self.0.0)
    }
}

impl std::error::Error for ClientNotConnected {}
