use crate::fixtures::request_handler::a_request_id;
use crate::fixtures::topic::a_topic_id;
use broker::{ClientId, TopicId};
use protocol::{Frame, FrameCodec, Packet, RequestId};

pub fn a_subscribe_request() -> SubscriptionRequestBuilder {
    SubscriptionRequestBuilder {
        request_id: a_request_id(),
        topic_id: a_topic_id(),
        operation: Operation::Subscribe,
        target: None,
    }
}

pub fn an_unsubscribe_request() -> SubscriptionRequestBuilder {
    SubscriptionRequestBuilder {
        operation: Operation::Unsubscribe,
        ..a_subscribe_request()
    }
}

enum Operation {
    Subscribe,
    Unsubscribe,
}

pub struct SubscriptionRequestBuilder {
    request_id: RequestId,
    topic_id: TopicId,
    operation: Operation,
    target: Option<ClientId>,
}

impl SubscriptionRequestBuilder {
    pub fn for_client(mut self, client_id: ClientId) -> Self {
        self.target = Some(client_id);
        self
    }

    pub fn with_request_id(mut self, request_id: RequestId) -> Self {
        self.request_id = request_id;
        self
    }

    pub fn with_topic_id(mut self, topic_id: TopicId) -> Self {
        self.topic_id = topic_id;
        self
    }

    pub fn build(self) -> Vec<u8> {
        let topic_id = protocol::TopicId(self.topic_id.0);
        let target = self.target.map(|client_id| protocol::ClientSubscription {
            client_id: protocol::ClientId(client_id.0),
            topic_id,
        });
        let packet = match (self.operation, target) {
            (Operation::Subscribe, None) => Packet::Subscribe(topic_id),
            (Operation::Unsubscribe, None) => Packet::Unsubscribe(topic_id),
            (Operation::Subscribe, Some(target)) => Packet::SubscribeClient(target),
            (Operation::Unsubscribe, Some(target)) => Packet::UnsubscribeClient(target),
        };
        encode_frame(Frame {
            request_id: self.request_id,
            packet,
        })
    }

    pub fn build_incomplete(self) -> Vec<u8> {
        let mut bytes = self.build();
        bytes.pop();
        bytes
    }
}

fn encode_frame(frame: Frame<'_>) -> Vec<u8> {
    let mut bytes = Vec::new();
    FrameCodec::default()
        .encode_into(frame, &mut bytes)
        .unwrap();
    bytes
}
