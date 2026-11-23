use super::{FRAME_PREFIX_BYTES, encoded_frame};
use protocol::{Frame, Packet, RequestId};

pub(crate) struct Reply {
    packet: Packet<'static>,
    change_request_id: bool,
    truncated: bool,
    invalid_version: bool,
}

pub(crate) fn a_reply() -> Reply {
    Reply {
        packet: Packet::SubscribeAccepted,
        change_request_id: false,
        truncated: false,
        invalid_version: false,
    }
}

impl Reply {
    pub(crate) fn with_packet(mut self, packet: Packet<'static>) -> Self {
        self.packet = packet;
        self
    }

    pub(crate) fn with_wrong_request_id(mut self) -> Self {
        self.change_request_id = true;
        self
    }

    pub(crate) fn truncated(mut self) -> Self {
        self.truncated = true;
        self
    }

    pub(crate) fn with_unsupported_version(mut self) -> Self {
        self.invalid_version = true;
        self
    }

    pub(super) fn encode(&self, request_id: RequestId) -> Vec<u8> {
        let request_id = RequestId(request_id.0 + u64::from(self.change_request_id));
        let mut bytes = encoded_frame(Frame {
            request_id,
            packet: self.packet,
        });
        if self.invalid_version {
            bytes[FRAME_PREFIX_BYTES] = protocol::PROTOCOL_VERSION + 1;
        }
        if self.truncated {
            bytes.pop();
        }
        bytes
    }

    pub(super) fn is_truncated(&self) -> bool {
        self.truncated
    }
}
