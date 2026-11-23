use crate::fixtures::within_timeout;
use communication::quic::RecvStream;
use protocol::{FrameCodec, MIN_FRAME_LENGTH_PREFIX_BYTES};

pub(super) async fn read_frame(stream: &mut RecvStream) -> Vec<u8> {
    within_timeout(async {
        let codec = FrameCodec::default();
        let mut frame = Vec::new();
        read_until(stream, &mut frame, MIN_FRAME_LENGTH_PREFIX_BYTES).await;
        let prefix_length = codec.required_prefix_length(&frame);
        read_until(stream, &mut frame, prefix_length).await;
        let frame_length = codec.declared_frame_length(&frame).unwrap().unwrap();
        read_until(stream, &mut frame, frame_length).await;
        frame
    })
    .await
}

async fn read_until(stream: &mut RecvStream, frame: &mut Vec<u8>, length: usize) {
    let received = frame.len();
    frame.resize(length, 0);
    stream.read_exact(&mut frame[received..]).await.unwrap();
}
