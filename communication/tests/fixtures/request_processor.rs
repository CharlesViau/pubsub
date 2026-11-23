use crate::{
    ClientId, Publication, PublicationPermissionRejection, PublishRejection, Reliability,
    RequestHandler, RequestProcessingError, SubscriptionRejection, TopicId,
};
use protocol::{
    DecodedFrame, EncodeError, Frame, FrameCodec, Packet, RequestId, ServerProtocol,
    ServerProtocolError,
};
use std::sync::{Arc, Mutex};

pub const SUBSCRIBED_TOPIC: TopicId = TopicId(41);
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

pub fn an_unreliable_publication_datagram() -> Vec<u8> {
    publication_datagram(Reliability::Unreliable)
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

pub fn invalid_publication_datagrams() -> Vec<(&'static str, Vec<u8>, RequestProcessingError)> {
    let mut truncated = an_unreliable_publication_datagram();
    truncated.pop();
    let mut trailing = an_unreliable_publication_datagram();
    trailing.push(0);
    vec![
        (
            "truncated frame",
            truncated,
            RequestProcessingError::Decode(protocol::DecodeError::InvalidLength.into()),
        ),
        (
            "trailing bytes",
            trailing,
            RequestProcessingError::Decode(protocol::DecodeError::InvalidLength.into()),
        ),
        (
            "reliable frame",
            publication_datagram(Reliability::Reliable),
            RequestProcessingError::UnexpectedRequest,
        ),
    ]
}

fn publication_datagram(reliability: Reliability) -> Vec<u8> {
    let mut bytes = Vec::new();
    FrameCodec::default()
        .encode_into(
            Frame {
                request_id: RequestId::UNSOLICITED,
                packet: Packet::Publish(Publication {
                    topic_id: SUBSCRIBED_TOPIC,
                    reliability,
                    payload: PUBLICATION_PAYLOAD,
                }),
            },
            &mut bytes,
        )
        .unwrap();
    bytes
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
}
