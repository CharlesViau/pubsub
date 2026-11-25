//! The compact form of what travels in QUIC datagrams.
//!
//! A datagram already has a length, belongs to a connection whose protocol
//! version was agreed during the handshake, is never answered and is never
//! reliable. It therefore carries none of the envelope a stream frame needs:
//! its fields are variable-length integers, and the payload is everything
//! after them, up to the end of the datagram.
//!
//! A client datagram starts with one byte saying which of its two kinds it
//! is. A relay datagram is always a delivery, so it has no such byte.

use crate::{
    ClientId, DecodeError, Delivery, DirectMessage, EncodeError, Packet, Publish, Reliability,
    TopicId,
};
use serde::{Deserialize, Serialize};

/// What a client sends in a datagram, before the payload.
#[derive(Serialize, Deserialize)]
enum FromClient {
    Publication { topic_id: TopicId },
    DirectMessage { client_id: ClientId },
}

/// What precedes the payload of a delivery, the only datagram the relay
/// sends.
#[derive(Serialize, Deserialize)]
struct DeliveryFields {
    topic_id: TopicId,
    sender: ClientId,
}

pub(crate) fn encode_publication(
    topic_id: TopicId,
    payload: &[u8],
    output: &mut Vec<u8>,
    maximum: usize,
) -> Result<(), EncodeError> {
    encode(
        &FromClient::Publication { topic_id },
        payload,
        output,
        maximum,
    )
}

pub(crate) fn encode_direct_message(
    client_id: ClientId,
    payload: &[u8],
    output: &mut Vec<u8>,
    maximum: usize,
) -> Result<(), EncodeError> {
    encode(
        &FromClient::DirectMessage { client_id },
        payload,
        output,
        maximum,
    )
}

pub(crate) fn encode_delivery(
    delivery: Delivery<'_>,
    output: &mut Vec<u8>,
    maximum: usize,
) -> Result<(), EncodeError> {
    let fields = DeliveryFields {
        topic_id: delivery.topic_id,
        sender: delivery.sender,
    };
    encode(&fields, delivery.payload, output, maximum)
}

/// Reads a client datagram as the request it stands for.
pub(crate) fn decode_from_client(input: &[u8], maximum: usize) -> Result<Packet<'_>, DecodeError> {
    let (fields, payload) = decode::<FromClient>(input, maximum)?;
    Ok(match fields {
        FromClient::Publication { topic_id } => Packet::Publish(Publish {
            topic_id,
            reliability: Reliability::Unreliable,
            payload,
        }),
        FromClient::DirectMessage { client_id } => Packet::SendToClient(DirectMessage {
            client_id,
            reliability: Reliability::Unreliable,
            payload,
        }),
    })
}

pub(crate) fn decode_from_relay(input: &[u8], maximum: usize) -> Result<Delivery<'_>, DecodeError> {
    let (DeliveryFields { topic_id, sender }, payload) = decode(input, maximum)?;
    Ok(Delivery {
        topic_id,
        sender,
        reliability: Reliability::Unreliable,
        payload,
    })
}

/// Appends the fields, then the payload. Nothing is appended on failure.
fn encode(
    fields: &impl Serialize,
    payload: &[u8],
    output: &mut Vec<u8>,
    maximum: usize,
) -> Result<(), EncodeError> {
    let start = output.len();
    if let Err(error) = postcard::to_io(fields, &mut *output) {
        output.truncate(start);
        return Err(EncodeError::Serialization(error));
    }
    let length = (output.len() - start)
        .checked_add(payload.len())
        .ok_or(EncodeError::LengthOverflow)?;
    if length > maximum {
        output.truncate(start);
        return Err(EncodeError::FrameTooLarge { length, maximum });
    }
    output.extend_from_slice(payload);
    Ok(())
}

/// Splits a datagram into its fields and its payload, which is borrowed.
fn decode<'a, Fields: Deserialize<'a>>(
    input: &'a [u8],
    maximum: usize,
) -> Result<(Fields, &'a [u8]), DecodeError> {
    if input.len() > maximum {
        return Err(DecodeError::FrameTooLarge {
            length: input.len(),
            maximum,
        });
    }
    postcard::take_from_bytes(input).map_err(DecodeError::InvalidMessage)
}
