mod exchange;

use broker::infrastructure::protocol_handler::DeliveryEncoder;
use protocol::FrameCodec;
use std::num::NonZeroUsize;

pub use exchange::*;

pub const FRAME_PREFIX_BYTES: usize = size_of::<u32>();

pub fn a_delivery_encoder() -> DeliveryEncoder {
    DeliveryEncoder::new(FrameCodec::default())
}

pub fn an_encoder_without_body_capacity() -> DeliveryEncoder {
    DeliveryEncoder::new(FrameCodec::new(
        NonZeroUsize::new(FRAME_PREFIX_BYTES).unwrap(),
    ))
}
