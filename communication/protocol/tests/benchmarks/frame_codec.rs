use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use protocol::{Delivery, Frame, FrameCodec, Reliability, TopicId};
use std::hint::black_box;
use std::time::Duration;

const PAYLOAD_SIZES: [usize; 3] = [6, 32, 128];
const PAYLOAD_BYTE: u8 = 0xa5;

fn frame_codec(criterion: &mut Criterion) {
    let codec = FrameCodec::default();
    let mut group = criterion.benchmark_group("frame_codec");
    group.sample_size(30);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(2));

    for payload_size in PAYLOAD_SIZES {
        let payload = vec![PAYLOAD_BYTE; payload_size];
        let frame = Frame::delivery(Delivery {
            topic_id: TopicId(1),
            sender: protocol::ClientId::RELAY,
            reliability: Reliability::Reliable,
            payload: &payload,
        });
        let mut encoded = Vec::new();
        codec.encode_into(frame, &mut encoded).unwrap();
        println!(
            "payload_bytes={payload_size}, frame_bytes={}",
            encoded.len()
        );
        group.throughput(Throughput::Elements(1));
        group.bench_function(BenchmarkId::new("encode", payload_size), |bench| {
            let mut output = Vec::with_capacity(encoded.len());
            bench.iter(|| {
                output.clear();
                codec.encode_into(black_box(frame), &mut output).unwrap();
                black_box(output.as_slice());
            });
        });
        group.bench_function(BenchmarkId::new("decode", payload_size), |bench| {
            bench.iter(|| black_box(codec.decode(black_box(&encoded)).unwrap()));
        });
    }
    group.finish();
}

criterion_group!(benches, frame_codec);
criterion_main!(benches);
