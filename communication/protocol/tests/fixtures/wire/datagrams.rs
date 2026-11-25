//! Hand-written bytes of the compact datagram form, added in protocol
//! version 11: the fields as variable-length integers, then the payload up
//! to the end of the datagram. A client datagram starts with one byte saying
//! which kind it is; a relay datagram is always a delivery and has none.

use protocol::{ClientId, Delivery, DirectMessage, Reliability, TopicId};

/// Bytes before the payload of [`unreliable_publication_datagram_bytes`].
pub const PUBLICATION_DATAGRAM_FIELD_BYTES: usize = 6;
/// Bytes before the payload of [`unreliable_delivery_datagram_bytes`].
pub const DELIVERY_DATAGRAM_FIELD_BYTES: usize = 6;
/// First bytes that announce no kind of client datagram.
pub const UNKNOWN_DATAGRAM_KINDS: [u8; 3] = [2, 32, 255];

/// `a_publish()` sent by a client: kind 0, the topic, the payload.
pub fn unreliable_publication_datagram_bytes() -> Vec<u8> {
    vec![0, 196, 230, 136, 137, 1, b'f', b'i', b'r', b's', b't']
}

/// `a_delivery()` sent by the relay: the topic, the relay as sender, the
/// payload.
pub fn unreliable_delivery_datagram_bytes() -> Vec<u8> {
    vec![196, 230, 136, 137, 1, 0, b'f', b'i', b'r', b's', b't']
}

/// A relay datagram whose topic identifier does not fit in 32 bits.
pub fn a_delivery_datagram_with_an_oversized_topic() -> Vec<u8> {
    vec![255, 255, 255, 255, 255, 1, 0, b'f', b'i', b'r', b's', b't']
}

/// A message for one client, sent by a client: kind 1, the client, the
/// payload.
pub fn a_direct_message_datagram() -> (DirectMessage<'static>, Vec<u8>) {
    (
        DirectMessage {
            client_id: ClientId(42),
            reliability: Reliability::Unreliable,
            payload: b"hi",
        },
        vec![1, 42, b'h', b'i'],
    )
}

/// A delivery on topic 1 published by client 300, whose identifier takes
/// two bytes.
pub fn a_sender_stamped_delivery_datagram() -> (Delivery<'static>, Vec<u8>) {
    (
        Delivery::new(TopicId(1), b"hi")
            .sent_by(ClientId(300))
            .with_reliability(Reliability::Unreliable),
        vec![1, 172, 2, b'h', b'i'],
    )
}
