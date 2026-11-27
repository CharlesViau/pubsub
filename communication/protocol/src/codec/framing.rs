use super::{DecodeError, EncodeError};

pub const PROTOCOL_VERSION: u8 = 12;

pub const MIN_FRAME_LENGTH_PREFIX_BYTES: usize = size_of::<u16>();
pub const MAX_FRAME_LENGTH_PREFIX_BYTES: usize = MIN_FRAME_LENGTH_PREFIX_BYTES + size_of::<u32>();
const EXTENDED_LENGTH_MARKER: u16 = u16::MAX;
const VERSION_BYTES: usize = size_of::<u8>();

pub(super) struct DecodedEnvelope<'a> {
    pub serialized_frame: &'a [u8],
    pub consumed: usize,
}

struct FrameBounds {
    prefix_length: usize,
    frame_length: usize,
}

pub(super) fn append_header(
    serialized_length: usize,
    output: &mut Vec<u8>,
    maximum: usize,
) -> Result<(), EncodeError> {
    let body_length = encoded_body_length(serialized_length)?;
    let frame_length = validated_frame_length(body_length, maximum)?;

    output.reserve(frame_length);
    append_length_prefix(body_length, output);
    output.push(PROTOCOL_VERSION);
    Ok(())
}

fn append_length_prefix(body_length: u32, output: &mut Vec<u8>) {
    if body_length < u32::from(EXTENDED_LENGTH_MARKER) {
        output.extend_from_slice(&(body_length as u16).to_be_bytes());
    } else {
        output.extend_from_slice(&EXTENDED_LENGTH_MARKER.to_be_bytes());
        output.extend_from_slice(&body_length.to_be_bytes());
    }
}

fn encoded_body_length(serialized_length: usize) -> Result<u32, EncodeError> {
    let body_length = VERSION_BYTES
        .checked_add(serialized_length)
        .ok_or(EncodeError::LengthOverflow)?;
    u32::try_from(body_length).map_err(|_| EncodeError::LengthOverflow)
}

fn validated_frame_length(body_length: u32, maximum: usize) -> Result<usize, EncodeError> {
    let prefix_length = length_prefix_size(body_length);
    let body_length = usize::try_from(body_length).map_err(|_| EncodeError::LengthOverflow)?;
    let frame_length = prefix_length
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

fn length_prefix_size(body_length: u32) -> usize {
    if body_length < u32::from(EXTENDED_LENGTH_MARKER) {
        MIN_FRAME_LENGTH_PREFIX_BYTES
    } else {
        MAX_FRAME_LENGTH_PREFIX_BYTES
    }
}

pub(super) fn required_prefix_length(input: &[u8]) -> usize {
    match input.first_chunk::<MIN_FRAME_LENGTH_PREFIX_BYTES>() {
        Some(prefix) if u16::from_be_bytes(*prefix) == EXTENDED_LENGTH_MARKER => {
            MAX_FRAME_LENGTH_PREFIX_BYTES
        }
        _ => MIN_FRAME_LENGTH_PREFIX_BYTES,
    }
}

pub(super) fn read_envelope(
    input: &[u8],
    maximum: usize,
) -> Result<Option<DecodedEnvelope<'_>>, DecodeError> {
    let Some(bounds) = declared_frame_bounds(input, maximum)? else {
        return Ok(None);
    };
    let Some(body) = input.get(bounds.prefix_length..bounds.frame_length) else {
        return Ok(None);
    };
    let (&version, serialized_frame) = body.split_first().ok_or(DecodeError::InvalidLength)?;
    if version != PROTOCOL_VERSION {
        return Err(DecodeError::UnsupportedVersion(version));
    }
    Ok(Some(DecodedEnvelope {
        serialized_frame,
        consumed: bounds.frame_length,
    }))
}

pub(super) fn declared_frame_length(
    input: &[u8],
    maximum: usize,
) -> Result<Option<usize>, DecodeError> {
    Ok(declared_frame_bounds(input, maximum)?.map(|bounds| bounds.frame_length))
}

fn declared_frame_bounds(input: &[u8], maximum: usize) -> Result<Option<FrameBounds>, DecodeError> {
    let Some(body_length) = read_body_length(input)? else {
        return Ok(None);
    };
    validated_frame_bounds(body_length, maximum).map(Some)
}

fn read_body_length(input: &[u8]) -> Result<Option<u32>, DecodeError> {
    let Some((prefix, remainder)) = input.split_first_chunk::<MIN_FRAME_LENGTH_PREFIX_BYTES>()
    else {
        return Ok(None);
    };
    let short_length = u16::from_be_bytes(*prefix);
    if short_length != EXTENDED_LENGTH_MARKER {
        return Ok(Some(u32::from(short_length)));
    }
    let Some(extended) = remainder.first_chunk::<{ size_of::<u32>() }>() else {
        return Ok(None);
    };
    let body_length = u32::from_be_bytes(*extended);
    if body_length < u32::from(EXTENDED_LENGTH_MARKER) {
        return Err(DecodeError::InvalidLength);
    }
    Ok(Some(body_length))
}

fn validated_frame_bounds(body_length: u32, maximum: usize) -> Result<FrameBounds, DecodeError> {
    let prefix_length = length_prefix_size(body_length);
    let body_length = usize::try_from(body_length).map_err(|_| DecodeError::LengthOverflow)?;
    if body_length < VERSION_BYTES {
        return Err(DecodeError::InvalidLength);
    }
    let frame_length = prefix_length
        .checked_add(body_length)
        .ok_or(DecodeError::LengthOverflow)?;
    if frame_length > maximum {
        return Err(DecodeError::FrameTooLarge {
            length: frame_length,
            maximum,
        });
    }
    Ok(FrameBounds {
        prefix_length,
        frame_length,
    })
}
