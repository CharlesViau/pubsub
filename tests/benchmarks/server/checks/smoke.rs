use crate::server::{Error, Identity, SERVER_NAME, ServerProcess, settings::Settings};
use communication::TopicId;
use communication::quic::Endpoint;
use communication::{RelayConnection, RelayConnectionConfig};
use std::io::ErrorKind;
use std::net::UdpSocket;
use std::num::{NonZeroU32, NonZeroUsize};

const COMMAND_CAPACITY: usize = 8;
const REGISTERED_TOPIC: TopicId = TopicId(1);

fn settings() -> Settings {
    Settings {
        workers: NonZeroUsize::MIN,
        topics: NonZeroU32::MIN,
        max_connections: NonZeroUsize::MIN,
        command_capacity: NonZeroUsize::new(COMMAND_CAPACITY).unwrap(),
        mailbox_capacity: NonZeroUsize::MIN,
        delivery_batch_size: NonZeroUsize::MIN,
    }
}

pub async fn run() -> Result<(), Error> {
    let identity = Identity::generate()?;
    let (mut server, address) = ServerProcess::start(&settings(), &identity).await?;
    let occupied = UdpSocket::bind(address).err().map(|error| error.kind());
    let mut client = RelayConnection::connect(RelayConnectionConfig::new(
        address,
        SERVER_NAME,
        identity.client_config()?,
    ))
    .await?;
    client.subscribe(REGISTERED_TOPIC).await?;
    let before = server.snapshot_traffic().await?;
    client.unsubscribe(REGISTERED_TOPIC).await?;
    let after = server.snapshot_traffic().await?;

    server.shutdown().await?;
    client.close().await?;
    let released = Endpoint::server(identity.server_config()?, address)?;
    let rebound_address = released.local_addr()?;
    released.close(0_u32.into(), b"smoke test finished");
    released.wait_idle().await;

    assert_eq!(occupied, Some(ErrorKind::AddrInUse));
    assert_eq!(
        [before.counters.connections, after.counters.connections],
        [1, 1]
    );
    assert!(before.counters.udp_bytes_sent > 0);
    assert!(after.counters.udp_bytes_sent > before.counters.udp_bytes_sent);
    assert!(after.counters.udp_datagrams_sent >= before.counters.udp_datagrams_sent);
    assert!(after.elapsed >= before.elapsed);
    assert_eq!(rebound_address, address);
    Ok(())
}
