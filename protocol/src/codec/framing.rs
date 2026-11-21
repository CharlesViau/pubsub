use super::{DecodeError, EncodeError};

pub const PROTOCOL_VERSION: u8 = 2;

const LENGTH_PREFIX_BYTES: usize = size_of::<u32>();
const VERSION_BYTES: usize = size_of::<u8>();

pub(super) struct DecodedEnvelope<'a> {
    pub serialized_frame: &'a [u8],
    pub consumed: usize,
}

pub(super) fn append_header(
    serialized_length: usize,
    output: &mut Vec<u8>,
    maximum: usize,
) -> Result<(), EncodeError> {
    let body_length = encoded_body_length(serialized_length)?;
    let frame_length = validated_frame_length(body_length, maximum)?;

    output.reserve(frame_length);
    output.extend_from_slice(&body_length.to_be_bytes());
    output.push(PROTOCOL_VERSION);
    Ok(())
}

fn encoded_body_length(serialized_length: usize) -> Result<u32, EncodeError> {
    let body_length = VERSION_BYTES
        .checked_add(serialized_length)
        .ok_or(EncodeError::LengthOverflow)?;
    u32::try_from(body_length).map_err(|_| EncodeError::LengthOverflow)
}

fn validated_frame_length(body_length: u32, maximum: usize) -> Result<usize, EncodeError> {
    let body_length = usize::try_from(body_length).map_err(|_| EncodeError::LengthOverflow)?;
    let frame_length = LENGTH_PREFIX_BYTES
        .checked_add(body_length)
        .ok_or(EncodeError::LengthOverflow)?;
    if frame_length > maximum {
        return Err(EncodeError::FrameTooLarge {
            length: frame_length,
            maximum,
        });
    }
    Ok(frame_length)
}

pub(super) fn read_envelope(
    input: &[u8],
    maximum: usize,
) -> Result<Option<DecodedEnvelope<'_>>, DecodeError> {
    let Some(body) = complete_frame_body(input, maximum)? else {
        return Ok(None);
    };
    let (&version, serialized_frame) = body.split_first().ok_or(DecodeError::InvalidLength)?;
    if version != PROTOCOL_VERSION {
        return Err(DecodeError::UnsupportedVersion(version));
    }
    Ok(Some(DecodedEnvelope {
        serialized_frame,
        consumed: LENGTH_PREFIX_BYTES + body.len(),
    }))
}

fn complete_frame_body(input: &[u8], maximum: usize) -> Result<Option<&[u8]>, DecodeError> {
    let Some((prefix, _)) = input.split_first_chunk::<LENGTH_PREFIX_BYTES>() else {
        return Ok(None);
    };
    let frame_length = declared_frame_length(u32::from_be_bytes(*prefix), maximum)?;
    Ok(input.get(LENGTH_PREFIX_BYTES..frame_length))
}

fn declared_frame_length(body_length: u32, maximum: usize) -> Result<usize, DecodeError> {
    let body_length = usize::try_from(body_length).map_err(|_| DecodeError::LengthOverflow)?;
    if body_length < VERSION_BYTES {
        return Err(DecodeError::InvalidLength);
    }
    let frame_length = LENGTH_PREFIX_BYTES
        .checked_add(body_length)
        .ok_or(DecodeError::LengthOverflow)?;
    if frame_length > maximum {
        return Err(DecodeError::FrameTooLarge {
            length: frame_length,
            maximum,
        });
    }
    Ok(frame_length)
}
