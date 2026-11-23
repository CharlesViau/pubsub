use protocol::FrameCodec;
use std::num::NonZeroUsize;

#[derive(Debug, Clone, Copy)]
pub struct MessageLimits {
    maximum: NonZeroUsize,
}

impl MessageLimits {
    pub fn new(maximum: NonZeroUsize) -> Self {
        Self { maximum }
    }

    pub fn max_message_bytes(self) -> usize {
        self.maximum.get()
    }

    pub(crate) fn codec(self) -> FrameCodec {
        FrameCodec::new(self.maximum)
    }
}

impl Default for MessageLimits {
    fn default() -> Self {
        FrameCodec::default().into()
    }
}

impl From<FrameCodec> for MessageLimits {
    fn from(codec: FrameCodec) -> Self {
        Self::new(NonZeroUsize::new(codec.max_frame_length()).expect("the codec limit is positive"))
    }
}
