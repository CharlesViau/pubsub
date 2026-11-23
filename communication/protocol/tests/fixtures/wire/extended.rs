use super::{EXTENDED_PREFIX_BYTES, a_maximum_payload};

pub const FIRST_EXTENDED_BODY_LENGTH: usize = u16::MAX as usize;
pub const FIRST_EXTENDED_FRAME_LENGTH: usize = FIRST_EXTENDED_BODY_LENGTH + EXTENDED_PREFIX_BYTES;
pub const FIRST_EXTENDED_PREFIX: [u8; EXTENDED_PREFIX_BYTES] = [0xff, 0xff, 0, 0, 0xff, 0xff];
const PUBLICATION_BODY_OVERHEAD: usize = 20;
const PAYLOAD_FILL_BYTE: u8 = 0xa5;

pub fn a_first_extended_payload() -> Vec<u8> {
    vec![PAYLOAD_FILL_BYTE; FIRST_EXTENDED_BODY_LENGTH - PUBLICATION_BODY_OVERHEAD]
}

pub fn first_extended_publication_bytes() -> Vec<u8> {
    let mut bytes = vec![
        0xff, 0xff, 0, 0, 0xff, 0xff, 10, 136, 142, 152, 168, 192, 224, 128, 129, 1, 0, 196, 230,
        136, 137, 1, 0, 0xeb, 0xff, 3,
    ];
    bytes.extend_from_slice(&a_first_extended_payload());
    bytes
}

pub fn last_short_publication_bytes() -> Vec<u8> {
    let mut bytes = vec![
        0xff, 0xfe, 10, 136, 142, 152, 168, 192, 224, 128, 129, 1, 0, 196, 230, 136, 137, 1, 0,
        0xea, 0xff, 3,
    ];
    bytes.extend_from_slice(&a_maximum_payload());
    bytes
}
