//! The decoders read bytes that anyone on the internet can send. Whatever
//! those bytes are, decoding must answer with a value or an error: never a
//! panic, and never a frame that claims more bytes than it was given.

use crate::fixtures::client_protocol::{a_client_protocol, a_request_id};
use crate::fixtures::server_protocol::a_server_protocol;
use crate::fixtures::*;
use protocol::{FrameCodec, PresenceEvent, ReplyKind, ServerProtocol};
use std::panic::catch_unwind;

const ROUNDS: usize = 100_000;
const SEED: u64 = 0x9E37_79B9_7F4A_7C15;
const LONGEST_RANDOM_INPUT: usize = 64;

/// A small deterministic generator, so a failing round can be replayed.
struct Noise(u64);

impl Noise {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }

    fn byte(&mut self) -> u8 {
        self.next() as u8
    }
}

fn valid_inputs() -> Vec<Vec<u8>> {
    let mut inputs = vec![
        reliable_publish_bytes(),
        unreliable_publish_bytes(),
        publish_accepted_bytes(),
        reliable_delivery_bytes(),
        unreliable_delivery_bytes(),
        authentication_bytes(),
    ];
    inputs.extend(runtime_operation_wire_cases().map(|(_, bytes)| bytes));
    inputs.extend(disconnection_wire_cases().map(|(_, bytes)| bytes));
    inputs.extend([
        unreliable_publication_datagram_bytes(),
        unreliable_delivery_datagram_bytes(),
        a_direct_message_datagram().1,
        a_sender_stamped_delivery_datagram().1,
    ]);
    inputs.extend(presence_wire_cases().map(|(_, bytes)| bytes));
    inputs
}

/// Damages a valid input the ways a careless or hostile sender would.
fn damage(noise: &mut Noise, mut bytes: Vec<u8>) -> Vec<u8> {
    match noise.below(5) {
        0 => {
            for _ in 0..=noise.below(3) {
                let position = noise.below(bytes.len());
                bytes[position] = noise.byte();
            }
        }
        1 => bytes.truncate(noise.below(bytes.len())),
        2 => {
            for _ in 0..=noise.below(16) {
                bytes.push(noise.byte());
            }
        }
        3 => {
            for position in 0..bytes.len().min(2) {
                bytes[position] = noise.byte();
            }
        }
        _ => {
            bytes = (0..noise.below(LONGEST_RANDOM_INPUT))
                .map(|_| noise.byte())
                .collect();
        }
    }
    bytes
}

/// Hands the bytes to every decoder that faces a peer.
fn decode_everywhere(bytes: &[u8]) {
    let codec = FrameCodec::default();
    if let Ok(Some(decoded)) = codec.decode(bytes) {
        assert!(decoded.consumed <= bytes.len());
    }
    let _ = codec.declared_frame_length(bytes);
    let server = a_server_protocol().build();
    if let Ok(Some(request)) = server.decode_request(bytes) {
        assert!(request.consumed <= bytes.len());
    }
    let _ = server.decode_unreliable_publication(bytes);
    let _ = server.decode_unreliable_request(bytes);
    let client = a_client_protocol();
    let _ = client.decode_reply(bytes, a_request_id(), ReplyKind::Publication);
    let _ = client.decode_reliable_delivery(bytes);
    let _ = client.decode_unreliable_delivery(bytes);
    let _ = PresenceEvent::decode(bytes);
}

#[test]
fn damaged_and_random_input_never_makes_a_decoder_panic_or_overread() {
    let inputs = valid_inputs();
    let mut noise = Noise(SEED);

    for round in 0..ROUNDS {
        let original = inputs[noise.below(inputs.len())].clone();
        let hostile = damage(&mut noise, original);

        let outcome = catch_unwind(|| decode_everywhere(&hostile));

        assert!(outcome.is_ok(), "round {round} failed on {hostile:?}");
    }
}

#[test]
fn every_valid_input_still_decodes_before_it_is_damaged() {
    for input in valid_inputs() {
        let decoded_as_frame = FrameCodec::default()
            .decode(&input)
            .is_ok_and(|frame| frame.is_some());
        let decoded_as_presence = PresenceEvent::decode(&input).is_ok();
        let decoded_as_datagram = a_server_protocol()
            .build()
            .decode_unreliable_request(&input)
            .is_ok()
            || a_client_protocol()
                .decode_unreliable_delivery(&input)
                .is_ok();

        assert!(
            decoded_as_frame || decoded_as_presence || decoded_as_datagram,
            "{input:?}"
        );
    }
}
