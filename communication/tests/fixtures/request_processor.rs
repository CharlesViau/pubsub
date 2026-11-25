use crate::{
    ClientId, Publication, PublicationPermissionRejection, PublishRejection, Reliability,
    RequestHandler, RequestProcessingError, SubscriptionRejection, TopicId,
};
use protocol::{
    ClientProtocol, DecodedFrame, Delivery, EncodeError, Frame, FrameCodec, FrameServerProtocol,
    Packet, RequestId, ServerProtocol, ServerProtocolError,
};
use std::sync::{Arc, Mutex};

pub const SUBSCRIBED_TOPIC: TopicId = TopicId(41);
/// A first byte that announces no kind of datagram.
const AN_UNKNOWN_DATAGRAM_KIND: u8 = 0x7f;
pub const INJECTED_RESPONSE: &[u8] = b"subscription confirmed";
const PUBLICATION_PAYLOAD: &[u8] = b"unreliable publication";

type Handled<ResultType, Rejection> = Result<Result<ResultType, Rejection>, RequestProcessingError>;

pub fn a_recording_handler() -> RecordingHandler {
    RecordingHandler {
        subscribed_topic: Arc::new(Mutex::new(None)),
        publications: Arc::new(Mutex::new(Vec::new())),
        publication_result: Ok(Ok(())),
    }
}

#[derive(Clone)]
pub struct RecordingHandler {
    subscribed_topic: Arc<Mutex<Option<TopicId>>>,
    publications: Arc<Mutex<Vec<RecordedPublication>>>,
    publication_result: Handled<(), PublishRejection>,
}

impl RecordingHandler {
    pub fn subscribed_topic(&self) -> Option<TopicId> {
        *self.subscribed_topic.lock().unwrap()
    }

    pub fn with_publication_rejection(mut self, reason: PublishRejection) -> Self {
        self.publication_result = Ok(Err(reason));
        self
    }

    pub fn with_publication_failure(mut self, error: RequestProcessingError) -> Self {
        self.publication_result = Err(error);
        self
    }

    pub fn publications(&self) -> Vec<RecordedPublication> {
        self.publications.lock().unwrap().clone()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedPublication {
    pub topic_id: TopicId,
    pub reliability: Reliability,
    pub payload: Vec<u8>,
}

pub fn an_unreliable_publication() -> RecordedPublication {
    RecordedPublication {
        topic_id: SUBSCRIBED_TOPIC,
        reliability: Reliability::Unreliable,
        payload: PUBLICATION_PAYLOAD.to_vec(),
    }
}

pub fn publication_rejections() -> [PublishRejection; 5] {
    [
        PublishRejection::TopicNotRegistered,
        PublishRejection::TopicQueueFull,
        PublishRejection::BrokerBusy,
        PublishRejection::Unauthorized,
        PublishRejection::ClientNotConnected,
    ]
}

/// Datagrams that stand for no request, with the error the protocol gives.
pub fn invalid_publication_datagrams() -> Vec<(&'static str, Vec<u8>, RequestProcessingError)> {
    let complete = an_unreliable_publication_datagram();
    let mut of_an_unknown_kind = complete.clone();
    of_an_unknown_kind[0] = AN_UNKNOWN_DATAGRAM_KIND;
    [
        ("cut inside its fields", complete[..1].to_vec()),
        ("unknown kind", of_an_unknown_kind),
    ]
    .into_iter()
    .map(|(case, bytes)| {
        let error = a_server_protocol()
            .decode_unreliable_request(&bytes)
            .expect_err("the datagram is malformed");
        (case, bytes, RequestProcessingError::from(error))
    })
    .collect()
}

/// A publication in the compact form a client sends in a datagram.
pub fn an_unreliable_publication_datagram() -> Vec<u8> {
    let mut bytes = Vec::new();
    ClientProtocol::new(FrameCodec::default())
        .encode_unreliable_publication(SUBSCRIBED_TOPIC, PUBLICATION_PAYLOAD, &mut bytes)
        .unwrap();
    bytes
}

fn a_server_protocol() -> FrameServerProtocol {
    FrameServerProtocol::new(FrameCodec::default())
}

impl RequestHandler for RecordingHandler {
    type PublicationOutput = ();
    type Error = RequestProcessingError;

    async fn publish(&self, publication: Publication<'_>) -> Handled<(), PublishRejection> {
        self.publications.lock().unwrap().push(RecordedPublication {
            topic_id: publication.topic_id,
            reliability: publication.reliability,
            payload: publication.payload.to_vec(),
        });
        self.publication_result.clone()
    }

    async fn subscribe(&self, topic_id: TopicId) -> Handled<(), SubscriptionRejection> {
        *self.subscribed_topic.lock().unwrap() = Some(topic_id);
        Ok(Ok(()))
    }

    async fn unsubscribe(&self, _topic_id: TopicId) -> Handled<(), SubscriptionRejection> {
        Err(RequestProcessingError::UnexpectedRequest)
    }

    async fn subscribe_client(
        &self,
        _client_id: ClientId,
        _topic_id: TopicId,
    ) -> Handled<(), SubscriptionRejection> {
        Err(RequestProcessingError::UnexpectedRequest)
    }

    async fn unsubscribe_client(
        &self,
        _client_id: ClientId,
        _topic_id: TopicId,
    ) -> Handled<(), SubscriptionRejection> {
        Err(RequestProcessingError::UnexpectedRequest)
    }

    async fn grant_publication(
        &self,
        _client_id: ClientId,
        _topic_id: TopicId,
    ) -> Handled<(), PublicationPermissionRejection> {
        Err(RequestProcessingError::UnexpectedRequest)
    }

    async fn revoke_publication(
        &self,
        _client_id: ClientId,
        _topic_id: TopicId,
    ) -> Handled<(), PublicationPermissionRejection> {
        Err(RequestProcessingError::UnexpectedRequest)
    }
}

pub struct EmptySubscriptionProtocol;

impl ServerProtocol for EmptySubscriptionProtocol {
    fn decode_request<'a>(
        &self,
        input: &'a [u8],
    ) -> Result<Option<DecodedFrame<'a>>, ServerProtocolError> {
        if !input.is_empty() {
            return Err(ServerProtocolError::UnexpectedPacket);
        }
        Ok(Some(DecodedFrame {
            frame: Frame {
                request_id: RequestId(1),
                packet: Packet::Subscribe(SUBSCRIBED_TOPIC),
            },
            consumed: 0,
        }))
    }

    fn encode_response(&self, _frame: Frame<'_>, output: &mut Vec<u8>) -> Result<(), EncodeError> {
        output.extend_from_slice(INJECTED_RESPONSE);
        Ok(())
    }

    fn encode_delivery(
        &self,
        _delivery: Delivery<'_>,
        output: &mut Vec<u8>,
    ) -> Result<(), EncodeError> {
        output.extend_from_slice(INJECTED_RESPONSE);
        Ok(())
    }
}
