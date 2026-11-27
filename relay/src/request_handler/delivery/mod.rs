mod mapper;

use broker::{Message, MessageEncoder};
use bytes::Bytes;
use communication::{MessageEncodeError, MessageLimits};

/// Turns a message into the bytes its recipients are sent.
pub struct DeliveryEncoder {
    encoder: communication::DeliveryEncoder,
    limits: MessageLimits,
}

impl DeliveryEncoder {
    pub fn new(limits: MessageLimits) -> Self {
        Self {
            encoder: communication::DeliveryEncoder::new(limits),
            limits,
        }
    }

    pub fn encode_into(
        &self,
        message: &Message,
        output: &mut Vec<u8>,
    ) -> Result<(), MessageEncodeError> {
        self.encoder.encode_into(mapper::delivery(message), output)
    }

    /// The bytes every recipient of `message` is sent: encoded the first
    /// time they are asked for, shared afterwards.
    ///
    /// The frame is kept in the message itself, so recipients share it
    /// without a table or a lock, and it is freed with the message.
    /// Connections on different threads may encode the same message at the
    /// same moment; one result is kept and all of them send it.
    pub fn frame_of(&self, message: &Message) -> Result<Bytes, MessageEncodeError> {
        message.encoded_with(self)
    }
}

impl MessageEncoder for DeliveryEncoder {
    type Error = MessageEncodeError;

    fn encode(&self, message: &Message) -> Result<Bytes, Self::Error> {
        let mut frame = Vec::new();
        self.encode_into(message, &mut frame)?;
        Ok(Bytes::from(frame))
    }

    fn validate_frame(&self, frame: &[u8]) -> Result<(), Self::Error> {
        let maximum = self.limits.max_message_bytes();
        if frame.len() > maximum {
            return Err(MessageEncodeError::frame_too_large(frame.len(), maximum));
        }
        Ok(())
    }
}
