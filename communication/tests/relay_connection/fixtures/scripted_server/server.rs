use super::peer::ScriptedPeer;
use super::{ACCESS_TOKEN, Reply};
use crate::fixtures::{SERVER_NAME, loopback_address, trusted_tls, within_timeout};
use communication::MessageLimits;
use communication::quic::{self, Endpoint};
use communication::{ConnectError, RelayConnection, RelayConnectionConfig};
use std::sync::Arc;
use std::time::Duration;

pub(crate) struct ScriptedServerBuilder {
    request_timeout: Duration,
    transport: quic::TransportConfig,
    message_limits: MessageLimits,
}

pub(crate) fn a_scripted_server() -> ScriptedServerBuilder {
    ScriptedServerBuilder {
        request_timeout: Duration::from_secs(5),
        transport: quic::TransportConfig::default(),
        message_limits: MessageLimits::default(),
    }
}

impl ScriptedServerBuilder {
    pub(crate) fn without_publication_datagrams(mut self) -> Self {
        self.transport.datagram_receive_buffer_size(None);
        self
    }

    pub(crate) fn with_message_limits(mut self, message_limits: MessageLimits) -> Self {
        self.message_limits = message_limits;
        self
    }

    pub(crate) fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    pub(crate) fn without_request_streams(mut self) -> Self {
        self.transport.max_concurrent_bidi_streams(0_u32.into());
        self
    }

    pub(crate) fn build(self) -> ScriptedServer {
        let (mut server_tls, client_tls) = trusted_tls();
        server_tls.transport_config(Arc::new(self.transport));
        ScriptedServer {
            endpoint: Endpoint::server(server_tls, loopback_address()).unwrap(),
            client_tls,
            request_timeout: self.request_timeout,
            message_limits: self.message_limits,
        }
    }
}

pub(crate) struct ScriptedServer {
    endpoint: Endpoint,
    client_tls: quic::ClientConfig,
    request_timeout: Duration,
    message_limits: MessageLimits,
}

impl ScriptedServer {
    pub(crate) async fn authenticate(
        &self,
        reply: Reply,
    ) -> (Result<RelayConnection, ConnectError>, ScriptedPeer, String) {
        let config = self.client_config().with_access_token(ACCESS_TOKEN);
        let (result, (peer, token)) = within_timeout(async {
            tokio::join!(RelayConnection::connect(config), async {
                let mut peer = self.accept().await;
                let token = peer.respond_to_authentication(reply).await;
                (peer, token)
            })
        })
        .await;
        (result, peer, token)
    }

    pub(crate) async fn connect(&self) -> (RelayConnection, ScriptedPeer) {
        let (client, peer) = within_timeout(async {
            tokio::join!(
                RelayConnection::connect(self.client_config()),
                self.accept()
            )
        })
        .await;
        (client.unwrap(), peer)
    }

    pub(crate) async fn accept(&self) -> ScriptedPeer {
        let incoming = within_timeout(self.endpoint.accept()).await.unwrap();
        ScriptedPeer::new(within_timeout(async { incoming.await }).await.unwrap())
    }

    pub(crate) async fn remote_close_error(&self, code: u32) -> quic::ConnectionError {
        let mut endpoint = Endpoint::client(loopback_address()).unwrap();
        endpoint.set_default_client_config(self.client_tls.clone());
        let connecting = endpoint
            .connect(self.endpoint.local_addr().unwrap(), SERVER_NAME)
            .unwrap();
        let (connection, peer) =
            within_timeout(async { tokio::join!(connecting, self.accept()) }).await;
        peer.close_with_code(code);
        let error = within_timeout(connection.unwrap().closed()).await;
        endpoint.close(0_u32.into(), b"fixture complete");
        within_timeout(endpoint.wait_idle()).await;
        error
    }

    pub(crate) async fn shutdown(self) {
        self.endpoint.close(0_u32.into(), b"fixture complete");
        within_timeout(self.endpoint.wait_idle()).await;
    }

    pub(crate) fn client_config(&self) -> RelayConnectionConfig {
        let mut config = RelayConnectionConfig::new(
            self.endpoint.local_addr().unwrap(),
            SERVER_NAME,
            self.client_tls.clone(),
        );
        config.request_timeout = self.request_timeout;
        config.message_limits = self.message_limits;
        config
    }
}
