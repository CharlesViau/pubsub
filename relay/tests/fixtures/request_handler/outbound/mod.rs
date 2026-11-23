mod exchange;

use crate::request_handler::DeliveryEncoder;
use communication::MessageLimits;
use std::num::NonZeroUsize;

pub use exchange::*;

pub const FRAME_PREFIX_BYTES: usize = size_of::<u16>();

pub fn a_delivery_encoder() -> DeliveryEncoder {
    DeliveryEncoder::new(MessageLimits::default())
}

pub fn an_encoder_without_body_capacity() -> DeliveryEncoder {
    DeliveryEncoder::new(MessageLimits::new(
        NonZeroUsize::new(FRAME_PREFIX_BYTES).unwrap(),
    ))
}
