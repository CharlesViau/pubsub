use crate::fixtures::quantization::fallback::*;
use crate::fixtures::{a_frame, a_publish};
use protocol::{FrameCodec, Packet};

#[test]
fn both_representations_remain_unchanged_opaque_publication_payloads() {
    let fallback = a_fallback_float_codec().build();
    let codec = FrameCodec::default();

    let received = [QUANTIZED_VALUE, RAW_VALUE].map(|value| {
        let payload = fallback.encode(value).unwrap();
        let frame = a_frame()
            .with_packet(Packet::Publish(
                a_publish().with_payload(payload.as_bytes()).build(),
            ))
            .build();
        let mut encoded = Vec::new();
        codec.encode_into(frame, &mut encoded).unwrap();
        let decoded = codec.decode(&encoded).unwrap().unwrap();
        let Packet::Publish(publication) = decoded.frame.packet else {
            panic!("the fixture contains a publication");
        };
        (
            publication.payload.to_vec(),
            decoded.consumed == encoded.len(),
        )
    });

    assert_eq!(
        received,
        [(QUANTIZED_BYTES.to_vec(), true), (RAW_BYTES.to_vec(), true)]
    );
}
