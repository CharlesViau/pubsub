use super::session::Session;
use super::{RelayConnection, RelayReceiver, RelaySender};
use crate::quic::{Endpoint, QuicConnection};
use crate::{ConnectError, RelayConnectionConfig};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;

pub(super) async fn connect(
    config: RelayConnectionConfig,
) -> Result<RelayConnection, ConnectError> {
    let mut endpoint = Endpoint::client(local_address(config.server_address))?;
    endpoint.set_default_client_config(config.connection_config);
    let connection = endpoint
        .connect(config.server_address, &config.server_name)?
        .await?;
    let connection = QuicConnection::new(connection, config.message_limits);
    let session = Arc::new(Session::new(endpoint, connection, config.shutdown_timeout));
    let requests = session
        .connection
        .open_requests(config.request_timeout)
        .await?;
    let mut sender = RelaySender::new(session.clone(), requests);
    let client_id = if let Some(access_token) = config.access_token {
        Some(
            sender
                .authenticate(&access_token)
                .await
                .map_err(ConnectError::Authentication)?,
        )
    } else {
        None
    };
    let receiver = RelayReceiver::new(session);
    Ok(RelayConnection {
        client_id,
        sender,
        receiver,
    })
}

fn local_address(server_address: SocketAddr) -> SocketAddr {
    let address = match server_address.ip() {
        IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
    };
    SocketAddr::new(address, 0)
}
