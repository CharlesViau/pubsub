#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientDisconnectReason {
    Disconnected,
    ResynchronizationRequired,
    /// A service asked for the client to be disconnected.
    DisconnectedByService,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ClientTraffic {
    pub udp_bytes_sent: u64,
    pub udp_datagrams_sent: u64,
}

pub trait ClientConnection: Send + Sync {
    fn is_open(&self) -> bool;
    fn request_delivery(&self);
    fn close(&self, reason: ClientDisconnectReason);
    fn traffic(&self) -> ClientTraffic;
}
