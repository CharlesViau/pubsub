use super::A_LARGEST_MESSAGE_BYTES;
use crate::fixtures::tls_config::{
    EXPECTED_APPLICATION_PROTOCOL, TlsExchange, a_tls_identity, connect_configurations,
};
use std::sync::Arc;
use transport::quic::tls::{client_config_from_pem, server_config_from_pem};
use transport::quic::{ClientConfig, ConnectionLimits, PeerStreams, ServerConfig, TransportConfig};

/// A connection between two ends that trust each other, each keeping the
/// QUIC library's own settings until it is given limits.
pub fn a_limited_connection() -> LimitedConnectionBuilder {
    let (server, client) = trusting_configurations();
    LimitedConnectionBuilder { server, client }
}

pub fn a_server_configuration() -> ServerConfig {
    trusting_configurations().0
}

pub fn a_client_configuration() -> ClientConfig {
    trusting_configurations().1
}

pub struct LimitedConnectionBuilder {
    server: ServerConfig,
    client: ClientConfig,
}

impl LimitedConnectionBuilder {
    /// Limits the server, whose client may open `streams`.
    pub fn with_server_limits(mut self, limits: ConnectionLimits, streams: PeerStreams) -> Self {
        self.server = limits
            .apply_to_server(self.server, streams, A_LARGEST_MESSAGE_BYTES)
            .unwrap();
        self
    }

    /// Limits the client, whose server may open `streams`.
    pub fn with_client_limits(mut self, limits: ConnectionLimits, streams: PeerStreams) -> Self {
        self.client = limits
            .apply_to_client(self.client, streams, A_LARGEST_MESSAGE_BYTES)
            .unwrap();
        self
    }

    /// The settings the server has before any limit is applied to it.
    pub fn with_server_settings(mut self, settings: TransportConfig) -> Self {
        self.server.transport_config(Arc::new(settings));
        self
    }

    pub async fn connect(self) -> TlsExchange {
        connect_configurations(self.server, self.client).await
    }
}

fn trusting_configurations() -> (ServerConfig, ClientConfig) {
    let identity = a_tls_identity().build();
    let server = server_config_from_pem(
        &identity.certificate_chain,
        &identity.private_key,
        EXPECTED_APPLICATION_PROTOCOL,
    )
    .unwrap();
    let client = client_config_from_pem(
        &identity.trusted_certificates,
        EXPECTED_APPLICATION_PROTOCOL,
    )
    .unwrap();
    (server, client)
}
