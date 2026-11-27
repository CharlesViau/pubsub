use crate::fixtures::payload::a_payload;
use crate::fixtures::topic::a_topic_id;
use broker::TopicId as BrokerTopicId;
use communication::MessageLimits;
use protocol::{
    ClientProtocol, DecodedFrame, Delivery, Frame, FrameCodec, Packet, Publish, PublishRejection,
    Reliability, RequestId, SubscriptionRejection, TopicId,
};

pub fn a_request_id() -> RequestId {
    RequestId(42)
}

pub fn another_request_id() -> RequestId {
    RequestId(43)
}

pub fn a_publish_request() -> PublishRequestBuilder<'static> {
    PublishRequestBuilder {
        request_id: a_request_id(),
        topic_id: TopicId(a_topic_id().0),
        reliability: Reliability::Reliable,
        payload: a_payload(),
    }
}

pub struct PublishRequestBuilder<'a> {
    request_id: RequestId,
    topic_id: TopicId,
    reliability: Reliability,
    payload: &'a [u8],
}

impl PublishRequestBuilder<'_> {
    pub fn with_request_id(mut self, request_id: RequestId) -> Self {
        self.request_id = request_id;
        self
    }

    pub fn with_topic_id(mut self, topic_id: BrokerTopicId) -> Self {
        self.topic_id = TopicId(topic_id.0);
        self
    }

    pub fn with_reliability(mut self, reliability: Reliability) -> Self {
        self.reliability = reliability;
        self
    }

    pub fn with_payload<'a>(self, payload: &'a [u8]) -> PublishRequestBuilder<'a> {
        PublishRequestBuilder { payload, ..self }
    }

    pub fn build(self) -> Vec<u8> {
        self.build_if_it_fits()
            .expect("the request fits in a frame")
    }

    /// `None` when the request is too large for one frame.
    pub fn build_if_it_fits(self) -> Option<Vec<u8>> {
        let mut bytes = Vec::new();
        FrameCodec::default()
            .encode_into(
                Frame {
                    request_id: self.request_id,
                    packet: Packet::Publish(Publish {
                        topic_id: self.topic_id,
                        reliability: self.reliability,
                        payload: self.payload,
                    }),
                },
                &mut bytes,
            )
            .ok()?;
        Some(bytes)
    }
}

/// The largest payload [`a_publish_request`] can carry: one more byte and
/// the request no longer fits in a frame. Its delivery also names the
/// sender, so it is larger than the request and does not fit.
pub fn the_largest_publishable_payload() -> Vec<u8> {
    let mut payload = vec![0; MessageLimits::default().max_message_bytes()];
    while a_publish_request()
        .with_payload(&payload)
        .build_if_it_fits()
        .is_none()
    {
        payload.pop();
    }
    payload
}

/// The largest payload of [`a_publish_request`] that the relay can deliver
/// once it has added `sender`. Worked out from the protocol alone, not from
/// the relay's own encoder.
pub fn the_largest_deliverable_payload(sender: broker::ClientId) -> Vec<u8> {
    let fits = |payload: &[u8]| {
        let delivery =
            Delivery::new(TopicId(a_topic_id().0), payload).sent_by(protocol::ClientId(sender.0));
        FrameCodec::default()
            .encode_into(Frame::delivery(delivery), &mut Vec::new())
            .is_ok()
    };
    let mut payload = the_largest_publishable_payload();
    while !fits(&payload) {
        payload.pop();
    }
    payload
}

/// One byte more than the relay can deliver, in a request that is itself
/// valid.
pub fn a_payload_one_byte_too_large_to_deliver(sender: broker::ClientId) -> Vec<u8> {
    let mut payload = the_largest_deliverable_payload(sender);
    payload.push(0);
    payload
}

fn encode_frame(frame: Frame<'_>) -> Vec<u8> {
    let mut bytes = Vec::new();
    FrameCodec::default()
        .encode_into(frame, &mut bytes)
        .unwrap();
    bytes
}

pub fn decode_frame(bytes: &[u8]) -> DecodedFrame<'_> {
    FrameCodec::default().decode(bytes).unwrap().unwrap()
}

/// Reads a delivery received in a datagram, which has no frame envelope,
/// and presents it as the frame it would be on a stream, so deliveries from
/// both channels compare alike.
pub fn decode_delivery_datagram(bytes: &[u8]) -> DecodedFrame<'_> {
    let delivery = ClientProtocol::new(FrameCodec::default())
        .decode_unreliable_delivery(bytes)
        .unwrap();
    DecodedFrame {
        frame: Frame::delivery(delivery),
        consumed: bytes.len(),
    }
}

pub fn a_response_buffer() -> Vec<u8> {
    encode_frame(Frame {
        request_id: another_request_id(),
        packet: Packet::PublishAccepted,
    })
}

pub fn an_incomplete_publication_request() -> Vec<u8> {
    let mut bytes = a_publish_request().build();
    bytes.pop();
    bytes
}

pub fn a_malformed_request() -> Vec<u8> {
    0_u32.to_be_bytes().to_vec()
}

pub fn nonrequest_frames() -> Vec<Vec<u8>> {
    [
        Packet::PublishAccepted,
        Packet::PublishRejected(PublishRejection::TopicNotRegistered),
        Packet::PublishRejected(PublishRejection::TopicQueueFull),
        Packet::SubscribeAccepted,
        Packet::SubscribeRejected(SubscriptionRejection::TopicNotRegistered),
        Packet::UnsubscribeAccepted,
        Packet::UnsubscribeRejected(SubscriptionRejection::TopicNotRegistered),
    ]
    .into_iter()
    .map(|packet| {
        encode_frame(Frame {
            request_id: a_request_id(),
            packet,
        })
    })
    .chain([encode_frame(Frame::delivery(Delivery::new(
        TopicId(a_topic_id().0),
        a_payload(),
    )))])
    .collect()
}

pub fn an_opaque_payload() -> &'static [u8] {
    &[0, 255, 128, 0]
}
