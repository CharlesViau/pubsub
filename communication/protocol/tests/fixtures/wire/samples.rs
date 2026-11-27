pub const SHORT_PREFIX_BYTES: usize = size_of::<u16>();
pub const EXTENDED_PREFIX_BYTES: usize = SHORT_PREFIX_BYTES + size_of::<u32>();
pub const EXPECTED_DEFAULT_MAX_FRAME_LENGTH: usize = 64 * 1024;
pub const PREVIOUS_PROTOCOL_VERSION: u8 = 11;
pub const UNSUPPORTED_PROTOCOL_VERSION: u8 = 13;

const MAX_PAYLOAD_FRAME_OVERHEAD_BYTES: usize = 22;
const PAYLOAD_FILL_BYTE: u8 = 0xa5;

pub fn reliable_publish_bytes() -> Vec<u8> {
    vec![
        0, 23, 12, 136, 142, 152, 168, 192, 224, 128, 129, 1, 0, 196, 230, 136, 137, 1, 0, 5, b'f',
        b'i', b'r', b's', b't',
    ]
}

pub fn unreliable_publish_bytes() -> Vec<u8> {
    vec![
        0, 23, 12, 136, 142, 152, 168, 192, 224, 128, 129, 1, 0, 196, 230, 136, 137, 1, 1, 5, b'f',
        b'i', b'r', b's', b't',
    ]
}

pub fn publish_accepted_bytes() -> Vec<u8> {
    vec![0, 11, 12, 136, 142, 152, 168, 192, 224, 128, 129, 1, 1]
}

pub fn publish_topic_not_registered_bytes() -> Vec<u8> {
    vec![0, 12, 12, 136, 142, 152, 168, 192, 224, 128, 129, 1, 2, 0]
}

pub fn publish_topic_queue_full_bytes() -> Vec<u8> {
    vec![0, 12, 12, 136, 142, 152, 168, 192, 224, 128, 129, 1, 2, 1]
}

pub fn legacy_publish_bytes() -> Vec<u8> {
    vec![
        0, 0, 0, 20, 1, 1, 1, 2, 3, 4, 5, 6, 7, 8, 0x11, 0x22, 0x33, 0x44, 1, b'f', b'i', b'r',
        b's', b't',
    ]
}

pub fn overflowing_request_id_bytes() -> Vec<u8> {
    vec![0, 12, 12, 255, 255, 255, 255, 255, 255, 255, 255, 255, 2, 1]
}

pub fn a_binary_payload() -> &'static [u8] {
    &[0, 255, 128, 10, 0]
}

pub fn a_maximum_payload() -> Vec<u8> {
    vec![PAYLOAD_FILL_BYTE; EXPECTED_DEFAULT_MAX_FRAME_LENGTH - MAX_PAYLOAD_FRAME_OVERHEAD_BYTES]
}

pub fn largest_length_prefix() -> [u8; EXTENDED_PREFIX_BYTES] {
    [0xff; EXTENDED_PREFIX_BYTES]
}
