use super::{SERVER_NAME, loopback_address, within_timeout};
use crate::quic::tls;
use protocol::APPLICATION_PROTOCOL;
use tls_fixtures::SelfSignedIdentity;
use transport::quic::{ClientConfig, Endpoint, ServerConfig};

pub async fn client_facade_connects() -> bool {
    let identity = SelfSignedIdentity::generate(SERVER_NAME).unwrap();
    let server = transport::quic::tls::server_config_from_pem(
        identity.certificate.as_bytes(),
        identity.private_key.as_bytes(),
        APPLICATION_PROTOCOL,
    )
    .unwrap();
    let client = tls::client_config_from_pem(identity.certificate.as_bytes()).unwrap();

    handshake_succeeds(server, client).await
}

pub async fn server_facade_connects() -> bool {
    let identity = SelfSignedIdentity::generate(SERVER_NAME).unwrap();
    let server = tls::server_config_from_pem(
        identity.certificate.as_bytes(),
        identity.private_key.as_bytes(),
    )
    .unwrap();
    let client = transport::quic::tls::client_config_from_pem(
        identity.certificate.as_bytes(),
        APPLICATION_PROTOCOL,
    )
    .unwrap();

    handshake_succeeds(server, client).await
}

async fn handshake_succeeds(server: ServerConfig, client: ClientConfig) -> bool {
    let server_endpoint = Endpoint::server(server, loopback_address()).unwrap();
    let mut client_endpoint = Endpoint::client(loopback_address()).unwrap();
    client_endpoint.set_default_client_config(client);
    let connecting = client_endpoint
        .connect(server_endpoint.local_addr().unwrap(), SERVER_NAME)
        .unwrap();
    let accepting = async { server_endpoint.accept().await.unwrap().await };
    let (client, server) = within_timeout(async { tokio::join!(connecting, accepting) }).await;
    let connected = client.is_ok() && server.is_ok();
    client_endpoint.close(0_u32.into(), b"fixture complete");
    server_endpoint.close(0_u32.into(), b"fixture complete");
    within_timeout(async {
        tokio::join!(client_endpoint.wait_idle(), server_endpoint.wait_idle());
    })
    .await;
    connected
}
