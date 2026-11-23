use super::super::ClientAcceptor;
use crate::RequestTimeouts;
use crate::quic::ClientError;
use crate::quic::authentication::{ConnectionAdmission, PlayerAdmission, authenticate_connection};
use crate::quic::client_connection::QuicClientConnection;
use crate::quic::delivery_encoding_cache::DeliveryEncodingCache;
use crate::quic::support_tests::fixtures::{
    ConnectionPair, a_client_id, a_connection_pair, a_topic_id, capacity_for_one, capacity_for_two,
    complete, is_ready,
};
use authentication::{AuthenticatedIdentity, AuthenticationFuture, AuthenticationGateway};
use broker::commands::RegisterTopic;
use broker::{
    Broker, BrokerHandle, BrokerTask, ClientNotConnected, Message, TokioCommandInbox, channel,
};
use communication::quic::{ConnectionError, RecvStream, SendStream};
use protocol::{AuthenticationRequest, Frame, FrameCodec, Packet, RequestId};
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::time::Instant;

const REGISTRATION_LIFETIME: Duration = Duration::from_secs(1);
const IDENTITY_LIFETIME: Duration = Duration::from_secs(60);
const ACCESS_TOKEN: &str = "a-valid-player-token";

pub struct ExpiredRegistration {
    pub waited_for_capacity: bool,
    pub error: ClientError,
    pub peer_closed: ConnectionError,
    pub remaining_client: Result<Option<Arc<Message>>, ClientNotConnected>,
}

pub async fn expire_registration_with_a_full_command_queue() -> ExpiredRegistration {
    let pair = a_connection_pair().await;
    let (mut player, _requests) = authenticate_player(&pair).await;
    let (acceptor, task) = a_full_command_broker();
    let connection = Arc::new(QuicClientConnection::new(pair.server.clone()));
    let (waited_for_capacity, error) =
        expire_while_waiting_for_capacity(&acceptor, &connection, &mut player).await;
    let peer_closed = complete(pair.client.closed()).await;
    drop(acceptor);
    let remaining_client = complete(task.run())
        .await
        .take_next_message_for_client(a_client_id());
    pair.close().await;
    ExpiredRegistration {
        waited_for_capacity,
        error,
        peer_closed,
        remaining_client,
    }
}

async fn authenticate_player(pair: &ConnectionPair) -> (PlayerAdmission, (SendStream, RecvStream)) {
    let (mut request, replies) = pair.open_request_stream().await;
    let gateway = AcceptedIdentity;
    let authentication =
        authenticate_connection(&pair.server, Some(&gateway), RequestTimeouts::default());
    let bytes = an_authentication_request();
    let (admission, sent) =
        complete(async { tokio::join!(authentication, request.write_all(&bytes)) }).await;
    sent.unwrap();
    let ConnectionAdmission::AuthenticatedPlayer(player) = admission.unwrap() else {
        panic!("the fixture authenticates a player");
    };
    (player, (request, replies))
}

fn a_full_command_broker() -> (ClientAcceptor, BrokerTask<TokioCommandInbox>) {
    let (handle, inbox) = channel(capacity_for_one());
    let _queued = handle
        .try_send(RegisterTopic {
            topic_id: a_topic_id(),
            max_pending_messages: capacity_for_two().get(),
        })
        .unwrap();
    (
        a_client_acceptor(handle),
        BrokerTask::new(Broker::default(), inbox),
    )
}

async fn expire_while_waiting_for_capacity(
    acceptor: &ClientAcceptor,
    connection: &Arc<QuicClientConnection>,
    player: &mut PlayerAdmission,
) -> (bool, ClientError) {
    let mut registration = pin!(acceptor.complete_player_admission(
        connection,
        a_client_id(),
        player,
        Instant::now() + REGISTRATION_LIFETIME,
    ));
    let waited = !is_ready(&mut registration).await;
    (waited, complete(registration).await.unwrap_err())
}

pub(super) fn a_client_acceptor(broker_handle: BrokerHandle) -> ClientAcceptor {
    ClientAcceptor {
        broker_handle,
        delivery_cache: Arc::new(DeliveryEncodingCache::new(
            communication::MessageLimits::default(),
            capacity_for_two(),
        )),
        message_limits: communication::MessageLimits::default(),
        client_mailbox_capacity: capacity_for_two().get(),
        service_mailbox_capacity: capacity_for_two().get(),
        player_publish_rate: None,
        reliable_lanes: std::num::NonZeroUsize::MIN,
        max_pending_connections: None,
        metrics: Default::default(),
        delivery_batch_size: capacity_for_two(),
        request_timeouts: RequestTimeouts::default(),
        authentication: None,
    }
}

fn an_authentication_request() -> Vec<u8> {
    let mut bytes = Vec::new();
    FrameCodec::default()
        .encode_into(
            Frame {
                request_id: RequestId(1),
                packet: Packet::Authenticate(AuthenticationRequest::new(ACCESS_TOKEN)),
            },
            &mut bytes,
        )
        .unwrap();
    bytes
}

struct AcceptedIdentity;

impl AuthenticationGateway for AcceptedIdentity {
    fn authenticate<'a>(&'a self, _token: &'a str) -> AuthenticationFuture<'a> {
        Box::pin(async {
            AuthenticatedIdentity::new(
                "https://identity.example.test/realms/game",
                "player-account",
                SystemTime::now() + IDENTITY_LIFETIME,
            )
        })
    }
}
