mod mapper;

use broker::Message;
use communication::{MessageEncodeError, MessageLimits};

pub struct DeliveryEncoder {
    encoder: communication::DeliveryEncoder,
}

impl DeliveryEncoder {
    pub fn new(limits: MessageLimits) -> Self {
        Self {
            encoder: communication::DeliveryEncoder::new(limits),
        }
    }

    pub fn encode_into(
        &self,
        message: &Message,
        output: &mut Vec<u8>,
    ) -> Result<(), MessageEncodeError> {
        self.encoder.encode_into(mapper::delivery(message), output)
    }
}
