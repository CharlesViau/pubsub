use crate::Frame;

use super::{DecodeError, EncodeError};

pub(super) fn serialized_length(frame: &Frame<'_>) -> Result<usize, EncodeError> {
    postcard::serialize_with_flavor(frame, postcard::ser_flavors::Size::default())
        .map_err(EncodeError::Serialization)
}

pub(super) fn serialize_into(frame: &Frame<'_>, output: &mut Vec<u8>) -> Result<(), EncodeError> {
    postcard::to_io(frame, output)
        .map(|_| ())
        .map_err(EncodeError::Serialization)
}

pub(super) fn deserialize(serialized_frame: &[u8]) -> Result<Frame<'_>, DecodeError> {
    let (frame, trailing_bytes) = postcard::take_from_bytes::<Frame<'_>>(serialized_frame)
        .map_err(DecodeError::InvalidMessage)?;
    if !trailing_bytes.is_empty() {
        return Err(DecodeError::InvalidLength);
    }
    Ok(frame)
}
