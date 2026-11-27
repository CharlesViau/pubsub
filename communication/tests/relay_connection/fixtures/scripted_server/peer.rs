use super::Reply;
use super::wire::read_frame;
use crate::fixtures::within_timeout;
use communication::quic::{Connection, ConnectionError, RecvStream, SendStream};
use protocol::{FrameCodec, Packet, RequestId};
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;

pub(crate) struct ScriptedPeer {
    connection: Connection,
    requests: Option<RequestStream>,
    deliveries: Option<SendStream>,
    /// Streams opened only to find out how many the client grants.
    granted_streams: Vec<SendStream>,
}

struct RequestStream {
    replies: SendStream,
    requests: RecvStream,
}

impl ScriptedPeer {
    pub(crate) fn a_payload_exceeding_the_datagram_limit(&self) -> Vec<u8> {
        vec![0; self.connection.max_datagram_size().unwrap() + 1]
    }

    pub(crate) async fn publication_datagram(&self) -> Vec<u8> {
        within_timeout(self.connection.read_datagram())
            .await
            .unwrap()
            .to_vec()
    }

    pub(crate) async fn respond_to_client_subscription(&mut self, reply: Reply) -> Packet<'static> {
        let bytes = read_frame(&mut self.request_stream().await.requests).await;
        let request = FrameCodec::default().decode(&bytes).unwrap().unwrap().frame;
        let packet = match request.packet {
            Packet::SubscribeClient(subscription) => Packet::SubscribeClient(subscription),
            Packet::UnsubscribeClient(subscription) => Packet::UnsubscribeClient(subscription),
            _ => panic!("targeted subscription request expected"),
        };
        let request_id = request.request_id;
        self.write_reply(request_id, reply).await;
        packet
    }

    pub(crate) async fn respond_to_publication_permission(
        &mut self,
        reply: Reply,
    ) -> Packet<'static> {
        let bytes = read_frame(&mut self.request_stream().await.requests).await;
        let request = FrameCodec::default().decode(&bytes).unwrap().unwrap().frame;
        let packet = match request.packet {
            Packet::GrantPublication(permission) => Packet::GrantPublication(permission),
            Packet::RevokePublication(permission) => Packet::RevokePublication(permission),
            _ => panic!("publication permission request expected"),
        };
        let request_id = request.request_id;
        self.write_reply(request_id, reply).await;
        packet
    }

    pub(crate) async fn respond_to_disconnection(&mut self, reply: Reply) -> Packet<'static> {
        let bytes = read_frame(&mut self.request_stream().await.requests).await;
        let request = FrameCodec::default().decode(&bytes).unwrap().unwrap().frame;
        let Packet::DisconnectClient(client_id) = request.packet else {
            panic!("disconnection request expected");
        };
        let request_id = request.request_id;
        self.write_reply(request_id, reply).await;
        Packet::DisconnectClient(client_id)
    }

    pub(crate) async fn respond_to_authentication(&mut self, reply: Reply) -> String {
        let bytes = read_frame(&mut self.request_stream().await.requests).await;
        let request = FrameCodec::default().decode(&bytes).unwrap().unwrap().frame;
        let Packet::Authenticate(authentication) = request.packet else {
            panic!("authentication must precede application requests");
        };
        let token = authentication.access_token().to_owned();
        let request_id = request.request_id;
        self.write_reply(request_id, reply).await;
        token
    }

    pub(super) fn new(connection: Connection) -> Self {
        Self {
            connection,
            requests: None,
            deliveries: None,
            granted_streams: Vec::new(),
        }
    }

    /// How many delivery streams the client lets this peer hold open at
    /// once, counting no further than `attempts`.
    pub(crate) async fn delivery_streams_granted(&mut self, attempts: usize) -> usize {
        while self.granted_streams.len() < attempts {
            let Some(stream) = ready_now(self.connection.open_uni()).await else {
                break;
            };
            self.granted_streams.push(stream.unwrap());
        }
        self.granted_streams.len()
    }

    /// Whether the client makes this peer wait for a stream both ends would
    /// write on.
    pub(crate) async fn waits_for_a_two_way_stream(&self) -> bool {
        ready_now(self.connection.open_bi()).await.is_none()
    }

    /// The largest datagram the client says it accepts.
    pub(crate) fn largest_datagram_bytes(&self) -> Option<usize> {
        self.connection.max_datagram_size()
    }

    pub(crate) async fn request_id(&mut self) -> RequestId {
        let bytes = read_frame(&mut self.request_stream().await.requests).await;
        FrameCodec::default()
            .decode(&bytes)
            .unwrap()
            .unwrap()
            .frame
            .request_id
    }

    pub(crate) async fn respond(&mut self, reply: Reply) -> RequestId {
        let request_id = self.request_id().await;
        self.write_reply(request_id, reply).await;
        request_id
    }

    pub(crate) async fn send_delivery_fragment(&mut self, bytes: &[u8]) {
        if self.deliveries.is_none() {
            self.deliveries = Some(within_timeout(self.connection.open_uni()).await.unwrap());
        }
        within_timeout(self.deliveries.as_mut().unwrap().write_all(bytes))
            .await
            .unwrap();
    }

    pub(crate) fn finish_deliveries(&mut self) {
        self.deliveries.as_mut().unwrap().finish().unwrap();
    }

    pub(crate) async fn delivery_stopped(&self) -> Option<communication::quic::VarInt> {
        within_timeout(self.deliveries.as_ref().unwrap().stopped())
            .await
            .unwrap()
    }

    pub(crate) fn send_delivery_datagram(&self, bytes: &[u8]) {
        self.connection
            .send_datagram(bytes.to_vec().into())
            .unwrap();
    }

    pub(crate) async fn closed(&self) -> ConnectionError {
        within_timeout(self.connection.closed()).await
    }

    pub(crate) fn require_resynchronization(&self) {
        self.close_with_code(protocol::RESYNCHRONIZATION_REQUIRED_CODE);
    }

    pub(crate) fn close_with_code(&self, code: u32) {
        self.connection.close(code.into(), b"scripted peer closure");
    }

    async fn write_reply(&mut self, request_id: RequestId, reply: Reply) {
        let bytes = reply.encode(request_id);
        let stream = self.request_stream().await;
        within_timeout(stream.replies.write_all(&bytes))
            .await
            .unwrap();
        if reply.is_truncated() {
            stream.replies.finish().unwrap();
        }
    }

    async fn request_stream(&mut self) -> &mut RequestStream {
        if self.requests.is_none() {
            let (replies, requests) = within_timeout(self.connection.accept_bi()).await.unwrap();
            self.requests = Some(RequestStream { replies, requests });
        }
        self.requests.as_mut().unwrap()
    }
}

/// What `operation` produces when it can finish without waiting.
async fn ready_now<T>(operation: impl Future<Output = T>) -> Option<T> {
    let mut operation = pin!(operation);
    poll_fn(|context| {
        Poll::Ready(match operation.as_mut().poll(context) {
            Poll::Ready(output) => Some(output),
            Poll::Pending => None,
        })
    })
    .await
}
