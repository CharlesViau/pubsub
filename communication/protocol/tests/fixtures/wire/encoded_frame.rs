use super::samples::{
    SHORT_PREFIX_BYTES, publish_accepted_bytes, publish_topic_not_registered_bytes,
    reliable_publish_bytes,
};

const VERSION_OFFSET: usize = SHORT_PREFIX_BYTES;
const PACKET_KIND_OFFSET: usize = 12;
const TOPIC_ID_OFFSET: usize = PACKET_KIND_OFFSET + size_of::<u8>();
const RELIABILITY_OFFSET: usize = 18;
const REJECTION_REASON_OFFSET: usize = 13;
const PAYLOAD_LENGTH_OFFSET: usize = 19;
const PAYLOAD_OFFSET: usize = PAYLOAD_LENGTH_OFFSET + size_of::<u8>();

const UNKNOWN_PACKET_KIND: u8 = 127;
const UNKNOWN_RELIABILITY: u8 = 2;
const UNKNOWN_REJECTION_REASON: u8 = 127;
const UNKNOWN_SUBSCRIPTION_REJECTION: u8 = 127;
const EXTRA_BODY_BYTE: u8 = 0;

pub fn an_encoded_frame() -> EncodedFrameBuilder {
    EncodedFrameBuilder {
        bytes: reliable_publish_bytes(),
    }
}

pub fn an_encoded_publish_acceptance() -> EncodedFrameBuilder {
    EncodedFrameBuilder {
        bytes: publish_accepted_bytes(),
    }
}

pub fn an_encoded_publish_rejection() -> EncodedFrameBuilder {
    EncodedFrameBuilder {
        bytes: publish_topic_not_registered_bytes(),
    }
}

pub fn reference_publication_payload(bytes: &[u8]) -> &[u8] {
    &bytes[PAYLOAD_OFFSET..]
}

pub fn frames_with_truncated_publications() -> Vec<Vec<u8>> {
    let body_length = reliable_publish_bytes().len() - SHORT_PREFIX_BYTES;
    (size_of::<u8>()..body_length)
        .map(|length| an_encoded_frame().with_truncated_body(length).build())
        .collect()
}

pub struct EncodedFrameBuilder {
    bytes: Vec<u8>,
}

impl EncodedFrameBuilder {
    pub(super) fn from_bytes(bytes: Vec<u8>) -> Self {
        Self { bytes }
    }

    fn with_body_length(mut self, length: usize) -> Self {
        self.bytes[..SHORT_PREFIX_BYTES]
            .copy_from_slice(&u16::try_from(length).unwrap().to_be_bytes());
        self
    }

    pub fn with_version(mut self, version: u8) -> Self {
        self.bytes[VERSION_OFFSET] = version;
        self
    }

    pub fn without_body(self) -> Self {
        self.with_truncated_body(0)
    }

    pub fn prefix_only(mut self) -> Self {
        self.bytes.truncate(SHORT_PREFIX_BYTES);
        self
    }

    pub fn with_extra_body_byte(mut self) -> Self {
        self.bytes.push(EXTRA_BODY_BYTE);
        let body_length = self.bytes.len() - SHORT_PREFIX_BYTES;
        self.with_body_length(body_length)
    }

    pub fn without_rejection_reason(self) -> Self {
        self.with_truncated_body(REJECTION_REASON_OFFSET - SHORT_PREFIX_BYTES)
    }

    pub fn without_topic_id(self) -> Self {
        self.with_truncated_body(TOPIC_ID_OFFSET - SHORT_PREFIX_BYTES)
    }

    pub fn with_truncated_topic_id(self) -> Self {
        let body_length = self.bytes.len() - SHORT_PREFIX_BYTES - 1;
        self.with_truncated_body(body_length)
    }

    pub fn with_unknown_subscription_rejection(mut self) -> Self {
        self.bytes[REJECTION_REASON_OFFSET] = UNKNOWN_SUBSCRIPTION_REJECTION;
        self
    }

    pub fn with_unknown_packet_kind(mut self) -> Self {
        self.bytes[PACKET_KIND_OFFSET] = UNKNOWN_PACKET_KIND;
        self
    }

    pub fn with_unknown_reliability(mut self) -> Self {
        self.bytes[RELIABILITY_OFFSET] = UNKNOWN_RELIABILITY;
        self
    }

    pub fn with_unknown_rejection(mut self) -> Self {
        self.bytes[REJECTION_REASON_OFFSET] = UNKNOWN_REJECTION_REASON;
        self
    }

    pub fn with_payload_length_beyond_frame(mut self) -> Self {
        let excessive_length = self.bytes.len() - PAYLOAD_OFFSET + 1;
        self.bytes[PAYLOAD_LENGTH_OFFSET] = u8::try_from(excessive_length).unwrap();
        self
    }

    pub fn with_suffix(mut self, bytes: &[u8]) -> Self {
        self.bytes.extend_from_slice(bytes);
        self
    }

    pub fn build(self) -> Vec<u8> {
        self.bytes
    }

    pub(super) fn with_truncated_body(mut self, length: usize) -> Self {
        self.bytes.truncate(SHORT_PREFIX_BYTES + length);
        self.with_body_length(length)
    }
}
