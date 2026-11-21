use protocol::{Frame, Packet, Publish, Reliability, RequestId, TopicId};

pub fn a_frame() -> FrameBuilder<'static> {
    FrameBuilder {
        request_id: RequestId(0x0102_0304_0506_0708),
        packet: Packet::Publish(a_publish().build()),
    }
}

pub struct FrameBuilder<'a> {
    request_id: RequestId,
    packet: Packet<'a>,
}

impl<'a> FrameBuilder<'a> {
    pub fn with_request_id(mut self, request_id: RequestId) -> Self {
        self.request_id = request_id;
        self
    }

    pub fn with_packet<'b>(self, packet: Packet<'b>) -> FrameBuilder<'b> {
        FrameBuilder {
            request_id: self.request_id,
            packet,
        }
    }

    pub fn build(self) -> Frame<'a> {
        Frame {
            request_id: self.request_id,
            packet: self.packet,
        }
    }
}

pub fn a_publish() -> PublishBuilder<'static> {
    PublishBuilder {
        topic_id: a_topic_id(),
        reliability: Reliability::Reliable,
        payload: b"first",
    }
}

pub fn a_topic_id() -> TopicId {
    TopicId(0x1122_3344)
}

pub struct PublishBuilder<'a> {
    topic_id: TopicId,
    reliability: Reliability,
    payload: &'a [u8],
}

impl<'a> PublishBuilder<'a> {
    pub fn with_topic_id(mut self, topic_id: TopicId) -> Self {
        self.topic_id = topic_id;
        self
    }

    pub fn with_reliability(mut self, reliability: Reliability) -> Self {
        self.reliability = reliability;
        self
    }

    pub fn with_payload<'b>(self, payload: &'b [u8]) -> PublishBuilder<'b> {
        PublishBuilder {
            topic_id: self.topic_id,
            reliability: self.reliability,
            payload,
        }
    }

    pub fn build(self) -> Publish<'a> {
        Publish {
            topic_id: self.topic_id,
            reliability: self.reliability,
            payload: self.payload,
        }
    }
}
