use super::encoded_frame::EncodedFrameBuilder;
use super::samples::LENGTH_PREFIX_BYTES;

const RELIABILITY_OFFSET: usize = 12;
const PAYLOAD_LENGTH_OFFSET: usize = RELIABILITY_OFFSET + size_of::<u8>();
const PAYLOAD_OFFSET: usize = PAYLOAD_LENGTH_OFFSET + size_of::<u8>();
const UNKNOWN_RELIABILITY: u8 = 127;

pub fn reliable_delivery_bytes() -> Vec<u8> {
    vec![
        0, 0, 0, 15, 2, 0, 9, 196, 230, 136, 137, 1, 0, 5, b'f', b'i', b'r', b's', b't',
    ]
}

pub fn unreliable_delivery_bytes() -> Vec<u8> {
    vec![
        0, 0, 0, 15, 2, 0, 9, 196, 230, 136, 137, 1, 1, 5, b'f', b'i', b'r', b's', b't',
    ]
}

pub fn empty_delivery_bytes() -> Vec<u8> {
    vec![0, 0, 0, 10, 2, 0, 9, 196, 230, 136, 137, 1, 0, 0]
}

pub fn an_encoded_delivery() -> EncodedFrameBuilder {
    EncodedFrameBuilder::from_bytes(reliable_delivery_bytes())
}

pub fn reference_delivery_payload(bytes: &[u8]) -> &[u8] {
    &bytes[PAYLOAD_OFFSET..]
}

pub fn delivery_bytes_with_unknown_reliability() -> Vec<u8> {
    let mut bytes = reliable_delivery_bytes();
    bytes[RELIABILITY_OFFSET] = UNKNOWN_RELIABILITY;
    bytes
}

pub fn an_encoded_delivery_with_payload_length_beyond_frame() -> EncodedFrameBuilder {
    let mut bytes = reliable_delivery_bytes();
    bytes[PAYLOAD_LENGTH_OFFSET] = u8::try_from(bytes.len() - PAYLOAD_OFFSET + 1).unwrap();
    EncodedFrameBuilder::from_bytes(bytes)
}

pub fn frames_with_truncated_deliveries() -> Vec<Vec<u8>> {
    let body_length = reliable_delivery_bytes().len() - LENGTH_PREFIX_BYTES;
    (size_of::<u8>()..body_length)
        .map(|length| an_encoded_delivery().with_truncated_body(length).build())
        .collect()
}
