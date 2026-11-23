mod fixtures;

use criterion::measurement::WallTime;
use criterion::{BenchmarkGroup, Criterion, Throughput};
use fixtures::{FallbackBatch, an_in_range_batch, an_out_of_range_batch};
use protocol::quantization::EncodedF32;
use std::hint::black_box;

pub(super) fn benchmark(criterion: &mut Criterion) {
    let in_range = an_in_range_batch();
    let out_of_range = an_out_of_range_batch();
    let values_per_batch = u64::try_from(in_range.values.len()).unwrap();

    let mut encoding = criterion.benchmark_group("fallback_encode");
    encoding.throughput(Throughput::Elements(values_per_batch));
    encode_values(&mut encoding, "in_range_quantized_3_bytes", &in_range);
    encode_values(&mut encoding, "out_of_range_raw_5_bytes", &out_of_range);
    encoding.finish();

    let mut decoding = criterion.benchmark_group("fallback_decode");
    decoding.throughput(Throughput::Elements(values_per_batch));
    decode_values(&mut decoding, "in_range_quantized_3_bytes", &in_range);
    decode_values(&mut decoding, "out_of_range_raw_5_bytes", &out_of_range);
    decoding.finish();
}

fn encode_values(group: &mut BenchmarkGroup<'_, WallTime>, name: &str, batch: &FallbackBatch) {
    let mut output: Vec<EncodedF32> = batch
        .values
        .iter()
        .map(|value| {
            batch
                .encoder
                .encode(*value)
                .expect("the fixture value is finite")
        })
        .collect();
    group.bench_function(name, |bencher| {
        bencher.iter(|| {
            let codec = black_box(&batch.encoder);
            let values = black_box(batch.values.as_slice());
            for (value, encoded) in values.iter().zip(&mut output) {
                *encoded = codec.encode(*value).expect("the fixture value is finite");
            }
            black_box(output.as_slice());
        });
    });
}

fn decode_values(group: &mut BenchmarkGroup<'_, WallTime>, name: &str, batch: &FallbackBatch) {
    let mut output = vec![0.0; batch.values.len()];
    group.bench_function(name, |bencher| {
        bencher.iter(|| {
            let codec = black_box(&batch.decoder);
            let encoded_values = black_box(batch.encoded_values.as_slice());
            for (encoded, value) in encoded_values.iter().zip(&mut output) {
                *value = codec
                    .decode(encoded.as_bytes())
                    .expect("the fixture bytes are valid");
            }
            black_box(output.as_slice());
        });
    });
}
