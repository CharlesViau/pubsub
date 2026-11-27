use super::client_configuration::client_config;
use super::{EXPECTED_APPLICATION_PROTOCOL, TlsIdentity, a_tls_identity};
use crate::fixtures::{SERVER_NAME, loopback_address, within_timeout};
use quinn::crypto::rustls::HandshakeData;
use transport::quic::tls::server_config_from_pem;
use transport::quic::{ClientConfig, Connection, ConnectionError, Endpoint, ServerConfig};

const OTHER_APPLICATION_PROTOCOL: &[u8] = b"another-protocol/1";

pub fn a_tls_exchange() -> TlsExchangeBuilder {
    TlsExchangeBuilder {
        identity: a_tls_identity().build(),
        trust_roots: None,
        server_name: SERVER_NAME,
        client_protocols: None,
    }
}

pub struct TlsExchangeBuilder {
    identity: TlsIdentity,
    trust_roots: Option<Vec<u8>>,
    server_name: &'static str,
    client_protocols: Option<Vec<Vec<u8>>>,
}

impl TlsExchangeBuilder {
    pub fn with_identity(mut self, identity: TlsIdentity) -> Self {
        self.identity = identity;
        self
    }

    pub fn with_trust_roots(mut self, trust_roots: Vec<u8>) -> Self {
        self.trust_roots = Some(trust_roots);
        self
    }

    pub fn with_server_name(mut self, server_name: &'static str) -> Self {
        self.server_name = server_name;
        self
    }

    pub fn with_other_client_protocol(mut self) -> Self {
        self.client_protocols = Some(vec![OTHER_APPLICATION_PROTOCOL.to_vec()]);
        self
    }

    pub fn without_client_protocol(mut self) -> Self {
        self.client_protocols = Some(Vec::new());
        self
    }

    pub async fn connect(self) -> TlsExchange {
        let server_name = self.server_name;
        let (client_endpoint, server_endpoint) = self.configure_endpoints();
        connect_endpoints(client_endpoint, server_endpoint, server_name).await
    }

    fn configure_endpoints(self) -> (Endpoint, Endpoint) {
        let server_config = server_config_from_pem(
            &self.identity.certificate_chain,
            &self.identity.private_key,
            EXPECTED_APPLICATION_PROTOCOL,
        )
        .unwrap();
        let roots = self
            .trust_roots
            .unwrap_or(self.identity.trusted_certificates);
        let client_config = client_config(&roots, self.client_protocols);
        bind_endpoints(server_config, client_config)
    }
}

pub struct TlsExchange {
    client_endpoint: Endpoint,
    server_endpoint: Endpoint,
    pub client: Result<Connection, ConnectionError>,
    pub server: Result<Connection, ConnectionError>,
}

impl TlsExchange {
    pub fn negotiated_protocol(&self) -> Option<Vec<u8>> {
        self.client
            .as_ref()
            .unwrap()
            .handshake_data()
            .unwrap()
            .downcast::<HandshakeData>()
            .unwrap()
            .protocol
    }

    pub async fn transfer_payload(&self, payload: &[u8]) -> Vec<u8> {
        let (_, received) = within_timeout(async {
            tokio::join!(
                send_payload(self.client.as_ref().unwrap(), payload),
                receive_payload(self.server.as_ref().unwrap(), payload.len())
            )
        })
        .await;
        received
    }

    pub async fn close(self) {
        self.client_endpoint.close(0u32.into(), b"fixture complete");
        self.server_endpoint.close(0u32.into(), b"fixture complete");
        within_timeout(async {
            tokio::join!(
                self.client_endpoint.wait_idle(),
                self.server_endpoint.wait_idle()
            );
        })
        .await;
    }
}

pub(in crate::fixtures) async fn connect_configurations(
    server: ServerConfig,
    client: ClientConfig,
) -> TlsExchange {
    let (client_endpoint, server_endpoint) = bind_endpoints(server, client);
    connect_endpoints(client_endpoint, server_endpoint, SERVER_NAME).await
}

async fn connect_endpoints(
    client_endpoint: Endpoint,
    server_endpoint: Endpoint,
    server_name: &str,
) -> TlsExchange {
    let (client, server) = handshake(&client_endpoint, &server_endpoint, server_name).await;
    TlsExchange {
        client_endpoint,
        server_endpoint,
        client,
        server,
    }
}

fn bind_endpoints(server: ServerConfig, client: ClientConfig) -> (Endpoint, Endpoint) {
    let server_endpoint = Endpoint::server(server, loopback_address()).unwrap();
    let mut client_endpoint = Endpoint::client(loopback_address()).unwrap();
    client_endpoint.set_default_client_config(client);
    (client_endpoint, server_endpoint)
}

async fn handshake(
    client: &Endpoint,
    server: &Endpoint,
    server_name: &str,
) -> (
    Result<Connection, ConnectionError>,
    Result<Connection, ConnectionError>,
) {
    let connecting = client
        .connect(server.local_addr().unwrap(), server_name)
        .unwrap();
    within_timeout(async {
        tokio::join!(connecting, async {
            server
                .accept()
                .await
                .expect("a TLS connection should arrive")
                .await
        })
    })
    .await
}

async fn send_payload(connection: &Connection, payload: &[u8]) {
    let mut stream = connection.open_uni().await.unwrap();
    stream.write_all(payload).await.unwrap();
    stream.finish().unwrap();
}

async fn receive_payload(connection: &Connection, expected_length: usize) -> Vec<u8> {
    let mut stream = connection.accept_uni().await.unwrap();
    stream.read_to_end(expected_length).await.unwrap()
}
