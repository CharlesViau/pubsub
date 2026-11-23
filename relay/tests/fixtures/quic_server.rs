use crate::{QuicServer, QuicServerConfig, QuicServerError, TopicConfig};
use broker::{Broker, BrokerCommand, Message, Reliability, RunningBroker, TopicId, channel};
use communication::quic::Endpoint;
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::time::Duration;

const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);
const TOPIC_CAPACITY: usize = 2;
const COMMAND_CAPACITY: usize = 16;
const DELIVERY_CACHE_CAPACITY: usize = 16;
const SERVER_NAME: &str = "localhost";

pub fn a_completed_server() -> QuicServer {
    let mut broker = Broker::default();
    broker.register_topic(a_topic_id(), TOPIC_CAPACITY);
    with_task(async { Ok(broker) })
}

pub fn a_panicked_server() -> QuicServer {
    with_task(async { panic!("intentional server task panic") })
}

pub fn a_server_with_a_panicked_broker() -> QuicServer {
    let config = a_server_config();
    let broker = RunningBroker::start(config.create_broker(), config.command_capacity);
    let _reply = broker.handle().try_send(PanicCommand).unwrap();
    let endpoint = a_server_endpoint();
    let broker_handle = broker.handle().clone();
    let server_task =
        super::super::supervise_connections(endpoint.clone(), config, broker, Default::default());
    QuicServer {
        endpoint,
        broker_handle,
        metrics: Default::default(),
        server_task: Some(tokio::spawn(server_task)),
    }
}

pub fn a_message() -> Message {
    Message {
        sender: None,
        wire_frame: Default::default(),
        topic_id: a_topic_id(),
        reliability: Reliability::Reliable,
        payload: b"first".to_vec(),
    }
}

pub async fn within_timeout<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .expect("the server task did not finish")
}

pub async fn accepts_no_more_connections(server: &QuicServer) -> bool {
    within_timeout(server.endpoint.accept()).await.is_none()
}

fn a_topic_id() -> TopicId {
    TopicId(1)
}

fn a_server_config() -> QuicServerConfig {
    QuicServerConfig {
        limits: Default::default(),
        authentication: None,
        command_capacity: NonZeroUsize::new(COMMAND_CAPACITY).unwrap(),
        client_mailbox_capacity: NonZeroUsize::new(TOPIC_CAPACITY).unwrap(),
        max_connections: NonZeroUsize::MIN,
        encoded_delivery_capacity: NonZeroUsize::new(DELIVERY_CACHE_CAPACITY).unwrap(),
        delivery_batch_size: NonZeroUsize::new(crate::DEFAULT_DELIVERY_BATCH_SIZE).unwrap(),
        connection_limits: crate::ConnectionLimits::default(),
        request_timeouts: crate::RequestTimeouts::default(),
        message_limits: communication::MessageLimits::default(),
        topics: vec![TopicConfig {
            topic_id: a_topic_id(),
            max_pending_messages: NonZeroUsize::new(TOPIC_CAPACITY).unwrap(),
        }],
    }
}

fn a_server_endpoint() -> Endpoint {
    let identity = tls_fixtures::SelfSignedIdentity::generate(SERVER_NAME).unwrap();
    let tls = communication::quic::tls::server_config_from_pem(
        identity.certificate.as_bytes(),
        identity.private_key.as_bytes(),
    )
    .unwrap();
    Endpoint::server(tls, SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap()
}

#[derive(Debug)]
struct PanicCommand;

impl BrokerCommand for PanicCommand {
    type Output = ();

    fn execute(self, _broker: &mut Broker) {
        panic!("intentional nested broker task panic");
    }
}

fn with_task(
    task: impl Future<Output = Result<Broker, QuicServerError>> + Send + 'static,
) -> QuicServer {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let (broker_handle, _inbox) = channel(NonZeroUsize::MIN);
    QuicServer {
        endpoint: Endpoint::client(address).unwrap(),
        broker_handle,
        metrics: Default::default(),
        server_task: Some(tokio::spawn(task)),
    }
}
