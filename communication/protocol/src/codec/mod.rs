mod error;
mod framing;
mod serialization;

use std::num::NonZeroUsize;

use crate::Frame;

pub use error::{DecodeError, EncodeError};
pub use framing::{MAX_FRAME_LENGTH_PREFIX_BYTES, MIN_FRAME_LENGTH_PREFIX_BYTES, PROTOCOL_VERSION};

pub const DEFAULT_MAX_FRAME_LENGTH: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodedFrame<'a> {
    pub frame: Frame<'a>,
    pub consumed: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct FrameCodec {
    max_frame_length: NonZeroUsize,
}

impl Default for FrameCodec {
    fn default() -> Self {
        Self::new(NonZeroUsize::new(DEFAULT_MAX_FRAME_LENGTH).expect("default maximum is nonzero"))
    }
}

impl FrameCodec {
    pub fn new(max_frame_length: NonZeroUsize) -> Self {
        Self { max_frame_length }
    }

    pub fn max_frame_length(&self) -> usize {
        self.max_frame_length.get()
    }

    pub fn declared_frame_length(&self, input: &[u8]) -> Result<Option<usize>, DecodeError> {
        framing::declared_frame_length(input, self.max_frame_length())
    }

    pub fn required_prefix_length(&self, input: &[u8]) -> usize {
        framing::required_prefix_length(input)
    }

    pub fn encode_into(&self, frame: Frame<'_>, output: &mut Vec<u8>) -> Result<(), EncodeError> {
        let serialized_length = serialization::serialized_length(&frame)?;
        let original_output_length = output.len();
        framing::append_header(serialized_length, output, self.max_frame_length())?;
        if let Err(error) = serialization::serialize_into(&frame, output) {
            output.truncate(original_output_length);
            return Err(error);
        }
        Ok(())
    }

    pub fn decode<'a>(&self, input: &'a [u8]) -> Result<Option<DecodedFrame<'a>>, DecodeError> {
        let Some(envelope) = framing::read_envelope(input, self.max_frame_length())? else {
            return Ok(None);
        };
        Ok(Some(DecodedFrame {
            frame: serialization::deserialize(envelope.serialized_frame)?,
            consumed: envelope.consumed,
        }))
    }
}
