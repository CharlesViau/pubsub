use crate::fixtures::quantization::*;
use crate::fixtures::{a_frame, a_publish};
use protocol::{FrameCodec, Packet};

#[test]
fn quantized_bytes_remain_an_unchanged_opaque_publication_payload() {
    let quantization = a_quantized_float_codec().build();
    let payload = quantization.encode(GOLDEN_VALUE).unwrap();
    let frame = a_frame()
        .with_packet(Packet::Publish(a_publish().with_payload(&payload).build()))
        .build();
    let codec = FrameCodec::default();
    let mut encoded = Vec::new();

    codec.encode_into(frame, &mut encoded).unwrap();
    let decoded = codec.decode(&encoded).unwrap().unwrap();
    let Packet::Publish(publication) = decoded.frame.packet else {
        panic!("the fixture contains a publication");
    };
    let reconstructed = quantization
        .decode(publication.payload.try_into().unwrap())
        .unwrap();

    assert_eq!(publication.payload, GOLDEN_BYTES);
    assert_eq!(reconstructed, GOLDEN_VALUE);
    assert_eq!(decoded.consumed, encoded.len());
}
