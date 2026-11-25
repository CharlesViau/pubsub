use super::scripted_server::a_delivery;
use super::{a_payload, another_payload};
use protocol::{
    ClientProtocol, Delivery, FrameCodec, FrameServerProtocol, Packet, ProtocolError, Reliability,
    ServerProtocol,
};

/// More continuation bytes than any identifier may have.
const AN_IDENTIFIER_THAT_NEVER_ENDS: [u8; 12] = [0xff; 12];

pub fn an_unreliable_delivery() -> Delivery<'static> {
    Delivery {
        reliability: Reliability::Unreliable,
        ..a_delivery()
    }
}

/// The datagram a relay sends for an unreliable delivery.
pub fn an_unreliable_datagram() -> Vec<u8> {
    a_datagram_carrying(an_unreliable_delivery())
}

pub fn mixed_deliveries() -> [(Vec<u8>, Reliability); 2] {
    [
        (another_payload().to_vec(), Reliability::Unreliable),
        (a_payload().to_vec(), Reliability::Reliable),
    ]
}

pub fn a_second_unreliable_datagram() -> Vec<u8> {
    a_datagram_carrying(Delivery {
        payload: another_payload(),
        ..an_unreliable_delivery()
    })
}

/// What a datagram sent by a client means to the relay.
pub fn the_request_in(datagram: &[u8]) -> Packet<'_> {
    FrameServerProtocol::new(FrameCodec::default())
        .decode_unreliable_request(datagram)
        .expect("the client sent a well-formed datagram")
}

/// Datagrams that stand for no delivery, with the error the client reports.
pub fn invalid_datagrams() -> Vec<(&'static str, Vec<u8>, ProtocolError)> {
    let complete = an_unreliable_datagram();
    [
        ("cut inside its fields", complete[..1].to_vec()),
        (
            "an identifier that never ends",
            AN_IDENTIFIER_THAT_NEVER_ENDS.to_vec(),
        ),
    ]
    .into_iter()
    .map(|(case, bytes)| {
        let error = ClientProtocol::new(FrameCodec::default())
            .decode_unreliable_delivery(&bytes)
            .expect_err("the datagram is malformed");
        (case, bytes, error)
    })
    .collect()
}

fn a_datagram_carrying(delivery: Delivery<'_>) -> Vec<u8> {
    let mut bytes = Vec::new();
    FrameServerProtocol::new(FrameCodec::default())
        .encode_delivery(delivery, &mut bytes)
        .unwrap();
    bytes
}
