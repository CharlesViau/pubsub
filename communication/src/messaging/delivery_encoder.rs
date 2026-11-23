use crate::{Delivery, MessageEncodeError, MessageLimits};
use protocol::{FrameServerProtocol, ServerProtocol};

pub struct DeliveryEncoder {
    protocol: FrameServerProtocol,
}

impl DeliveryEncoder {
    pub fn new(limits: MessageLimits) -> Self {
        Self {
            protocol: FrameServerProtocol::new(limits.codec()),
        }
    }

    pub fn encode_into(
        &self,
        delivery: Delivery<'_>,
        output: &mut Vec<u8>,
    ) -> Result<(), MessageEncodeError> {
        self.protocol
            .encode_delivery(delivery, output)
            .map_err(Into::into)
    }
}
