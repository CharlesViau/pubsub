pub const COMPACT_PREFIX_BYTES: usize = 2;
pub const EXTENDED_PREFIX_BYTES: usize = 6;
pub const FIRST_EXTENDED_FRAME_BYTES: usize = 65_541;
pub const MAX_EXTENDED_FRAME_BYTES: usize = u32::MAX as usize + EXTENDED_PREFIX_BYTES;
pub const FIRST_EXTENDED_PREFIX: [u8; EXTENDED_PREFIX_BYTES] = [0xff, 0xff, 0, 0, 0xff, 0xff];
pub const NONCANONICAL_EXTENDED_PREFIX: [u8; EXTENDED_PREFIX_BYTES] = [0xff, 0xff, 0, 0, 0, 1];
pub const OVERSIZED_EXTENDED_PREFIX: [u8; EXTENDED_PREFIX_BYTES] = [0xff; EXTENDED_PREFIX_BYTES];

pub fn an_extended_delivery() -> Vec<u8> {
    let mut frame = vec![0xff, 0xff, 0, 0, 0xff, 0xff, 8, 0, 9, 1, 0, 0xf7, 0xff, 3];
    frame.resize(FIRST_EXTENDED_FRAME_BYTES, 0xa5);
    frame
}
