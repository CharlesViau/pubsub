use super::exchange::connect_configurations;
use super::{EXPECTED_APPLICATION_PROTOCOL, TlsExchange, TlsIdentity, a_tls_identity};
use transport::quic::ClientConfig;
use transport::quic::tls::{
    client_config_from_pem, client_config_with_identity_from_pem,
    server_config_with_optional_client_auth_from_pem,
};

pub fn an_authenticated_tls_exchange() -> AuthenticatedTlsExchangeBuilder {
    let client = a_tls_identity().with_certificate_chain().build();
    AuthenticatedTlsExchangeBuilder {
        server: a_tls_identity().build(),
        trusted_clients: client.trusted_certificates.clone(),
        client: Some(client),
    }
}

pub struct AuthenticatedTlsExchangeBuilder {
    server: TlsIdentity,
    trusted_clients: Vec<u8>,
    client: Option<TlsIdentity>,
}

impl AuthenticatedTlsExchangeBuilder {
    pub fn without_client_identity(mut self) -> Self {
        self.client = None;
        self
    }

    pub fn with_client_identity(mut self, identity: TlsIdentity) -> Self {
        self.client = Some(identity);
        self
    }

    pub fn with_trusted_clients(mut self, certificates: Vec<u8>) -> Self {
        self.trusted_clients = certificates;
        self
    }

    pub async fn connect(self) -> TlsExchange {
        let server = server_config_with_optional_client_auth_from_pem(
            &self.server.certificate_chain,
            &self.server.private_key,
            &self.trusted_clients,
            EXPECTED_APPLICATION_PROTOCOL,
        )
        .unwrap();
        connect_configurations(server, self.client_config()).await
    }

    fn client_config(&self) -> ClientConfig {
        match &self.client {
            Some(identity) => client_config_with_identity_from_pem(
                &self.server.trusted_certificates,
                &identity.certificate_chain,
                &identity.private_key,
                EXPECTED_APPLICATION_PROTOCOL,
            )
            .unwrap(),
            None => client_config_from_pem(
                &self.server.trusted_certificates,
                EXPECTED_APPLICATION_PROTOCOL,
            )
            .unwrap(),
        }
    }
}
