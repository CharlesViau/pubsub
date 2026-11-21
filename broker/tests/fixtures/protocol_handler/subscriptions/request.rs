use crate::fixtures::protocol_handler::a_request_id;
use crate::fixtures::topic::a_topic_id;
use broker::domain::topic::TopicId;
use protocol::{Frame, FrameCodec, Packet, RequestId};

pub fn a_subscribe_request() -> SubscriptionRequestBuilder {
    SubscriptionRequestBuilder {
        request_id: a_request_id(),
        topic_id: a_topic_id(),
        operation: Operation::Subscribe,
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
}

impl SubscriptionRequestBuilder {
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
        let packet = match self.operation {
            Operation::Subscribe => Packet::Subscribe(topic_id),
            Operation::Unsubscribe => Packet::Unsubscribe(topic_id),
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
