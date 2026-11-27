mod exchange;

use crate::request_handler::DeliveryEncoder;
use broker::{Message, MessageEncoder};
use bytes::Bytes;
use communication::MessageLimits;
use std::convert::Infallible;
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

pub struct AnotherMessageEncoder;

impl MessageEncoder for AnotherMessageEncoder {
    type Error = Infallible;

    fn encode(&self, _: &Message) -> Result<Bytes, Self::Error> {
        Ok(Bytes::from_static(b"another encoding"))
    }

    fn validate_frame(&self, _: &[u8]) -> Result<(), Self::Error> {
        Ok(())
    }
}
