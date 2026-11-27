mod exchange;

use crate::request_handler::DeliveryEncoder;
use communication::MessageLimits;
use std::num::NonZeroUsize;
use std::sync::Arc;

pub use exchange::*;

pub const FRAME_PREFIX_BYTES: usize = size_of::<u16>();

pub fn a_delivery_encoder() -> DeliveryEncoder {
    DeliveryEncoder::new(MessageLimits::default())
}

/// The encoder a handler shares with the connections that deliver what it
/// admits.
pub fn a_shared_delivery_encoder() -> Arc<DeliveryEncoder> {
    Arc::new(a_delivery_encoder())
}

pub fn an_encoder_without_body_capacity() -> DeliveryEncoder {
    DeliveryEncoder::new(MessageLimits::new(
        NonZeroUsize::new(FRAME_PREFIX_BYTES).unwrap(),
    ))
}
