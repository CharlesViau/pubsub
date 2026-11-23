mod fallback;
mod fixtures;

use criterion::measurement::WallTime;
use criterion::{BenchmarkGroup, Criterion, Throughput, criterion_group, criterion_main};
use fixtures::{QuantizationBatch, a_quantization_batch};
use std::hint::black_box;
use std::time::Duration;

const WARM_UP_DURATION: Duration = Duration::from_secs(1);
const MEASUREMENT_DURATION: Duration = Duration::from_secs(3);
const SAMPLE_COUNT: usize = 30;

fn quantization(criterion: &mut Criterion) {
    let batch = a_quantization_batch();
    let values_per_batch = u64::try_from(batch.values.len()).unwrap();

    let mut encoding = criterion.benchmark_group("scalar_encode");
    encoding.throughput(Throughput::Elements(values_per_batch));
    encode_raw_values(&mut encoding, &batch);
    encode_quantized_values(&mut encoding, &batch);
    encoding.finish();

    let mut decoding = criterion.benchmark_group("scalar_decode");
    decoding.throughput(Throughput::Elements(values_per_batch));
    decode_raw_values(&mut decoding, &batch);
    decode_quantized_values(&mut decoding, &batch);
    decoding.finish();
}

fn encode_raw_values(group: &mut BenchmarkGroup<'_, WallTime>, batch: &QuantizationBatch) {
    let mut output = vec![[0; size_of::<f32>()]; batch.values.len()];
    group.bench_function("raw_f32_le_4_bytes", |bencher| {
        bencher.iter(|| {
            let values = black_box(batch.values.as_slice());
            for (value, bytes) in values.iter().zip(&mut output) {
                *bytes = value.to_le_bytes();
            }
            black_box(output.as_slice());
        });
    });
}

fn encode_quantized_values(group: &mut BenchmarkGroup<'_, WallTime>, batch: &QuantizationBatch) {
    let mut output = vec![[0; size_of::<u16>()]; batch.values.len()];
    group.bench_function("checked_quantized_u16_le_2_bytes", |bencher| {
        bencher.iter(|| {
            let codec = black_box(&batch.codec);
            let values = black_box(batch.values.as_slice());
            for (value, bytes) in values.iter().zip(&mut output) {
                *bytes = codec.encode(*value).expect("the fixture value is in range");
            }
            black_box(output.as_slice());
        });
    });
}

fn decode_raw_values(group: &mut BenchmarkGroup<'_, WallTime>, batch: &QuantizationBatch) {
    let mut output = vec![0.0; batch.values.len()];
    group.bench_function("raw_f32_le_4_bytes", |bencher| {
        bencher.iter(|| {
            let encoded = black_box(batch.raw_bytes.as_slice());
            for (bytes, value) in encoded.iter().zip(&mut output) {
                *value = f32::from_le_bytes(*bytes);
            }
            black_box(output.as_slice());
        });
    });
}

fn decode_quantized_values(group: &mut BenchmarkGroup<'_, WallTime>, batch: &QuantizationBatch) {
    let mut output = vec![0.0; batch.values.len()];
    group.bench_function("checked_quantized_u16_le_2_bytes", |bencher| {
        bencher.iter(|| {
            let codec = black_box(&batch.codec);
            let encoded = black_box(batch.quantized_bytes.as_slice());
            for (bytes, value) in encoded.iter().zip(&mut output) {
                *value = codec.decode(*bytes).expect("the fixture code is valid");
            }
            black_box(output.as_slice());
        });
    });
}

criterion_group! {
    name = benchmarks;
    config = Criterion::default()
        .without_plots()
        .warm_up_time(WARM_UP_DURATION)
        .measurement_time(MEASUREMENT_DURATION)
        .sample_size(SAMPLE_COUNT);
    targets = quantization, fallback::benchmark
}
criterion_main!(benchmarks);
