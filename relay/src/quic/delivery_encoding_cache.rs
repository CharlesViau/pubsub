use crate::request_handler::DeliveryEncoder;
use broker::Message;
use bytes::Bytes;
use communication::{MessageEncodeError, MessageLimits};
use std::num::NonZeroUsize;
use std::sync::Arc;

/// Encodes each message once, however many clients receive it.
///
/// The encoded frame is stored in the message itself, so recipients share
/// the bytes without a shared table or lock, and the bytes are freed with the
/// message. Connections on different threads may encode the same message at
/// the same moment; one result is kept and all of them send it.
pub(super) struct DeliveryEncodingCache {
    encoder: DeliveryEncoder,
}

impl DeliveryEncodingCache {
    /// `_capacity` is unused: frames live in their messages and need no
    /// bound of their own. It remains so existing configuration keeps working.
    pub(super) fn new(limits: MessageLimits, _capacity: NonZeroUsize) -> Self {
        Self {
            encoder: DeliveryEncoder::new(limits),
        }
    }

    pub(super) fn encode(&self, message: &Arc<Message>) -> Result<Bytes, MessageEncodeError> {
        if let Some(frame) = message.wire_frame.get() {
            return Ok(frame.clone());
        }
        let mut frame = Vec::new();
        self.encoder.encode_into(message, &mut frame)?;
        Ok(message.wire_frame.get_or_store(Bytes::from(frame)).clone())
    }
}
