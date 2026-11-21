mod mapper;

use crate::domain::message::Message;
use protocol::{EncodeError, FrameCodec};

pub struct DeliveryEncoder {
    codec: FrameCodec,
}

impl DeliveryEncoder {
    pub fn new(codec: FrameCodec) -> Self {
        Self { codec }
    }

    pub fn encode_into(&self, message: &Message, output: &mut Vec<u8>) -> Result<(), EncodeError> {
        self.codec
            .encode_into(mapper::delivery_frame(message), output)
    }
}
