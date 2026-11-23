use std::time::Duration;

const SUB_BUCKET_BITS: u32 = 6;
const SUB_BUCKETS: usize = 1 << SUB_BUCKET_BITS;
const LOGARITHMIC_BUCKETS: usize = (u64::BITS - SUB_BUCKET_BITS) as usize;
const BUCKET_COUNT: usize = SUB_BUCKETS * (1 + LOGARITHMIC_BUCKETS);
const MAX_PERCENTILE: u32 = 100;

pub struct LatencyHistogram {
    buckets: Box<[u64; BUCKET_COUNT]>,
    sample_count: u64,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self {
            buckets: Box::new([0; BUCKET_COUNT]),
            sample_count: 0,
        }
    }
}

impl LatencyHistogram {
    pub fn record(&mut self, latency: Duration) {
        let nanoseconds = u64::try_from(latency.as_nanos()).unwrap_or(u64::MAX);
        let bucket = &mut self.buckets[bucket_index(nanoseconds)];
        *bucket = bucket.saturating_add(1);
        self.sample_count = self.sample_count.saturating_add(1);
    }

    pub fn merge(&mut self, other: &Self) {
        for (bucket, &additional) in self.buckets.iter_mut().zip(other.buckets.iter()) {
            *bucket = bucket.saturating_add(additional);
        }
        self.sample_count = self.sample_count.saturating_add(other.sample_count);
    }

    pub fn count(&self) -> u64 {
        self.sample_count
    }

    pub fn percentile_upper_bound(&self, percentile: u32) -> Option<Duration> {
        if self.sample_count == 0 || percentile > MAX_PERCENTILE {
            return None;
        }
        let rank = (u128::from(self.sample_count) * u128::from(percentile))
            .div_ceil(u128::from(MAX_PERCENTILE))
            .max(1);
        let mut cumulative = 0_u128;
        for (index, &count) in self.buckets.iter().enumerate() {
            cumulative += u128::from(count);
            if cumulative >= rank {
                return Some(Duration::from_nanos(bucket_upper_bound(index)));
            }
        }
        None
    }
}

fn bucket_index(nanoseconds: u64) -> usize {
    if nanoseconds < SUB_BUCKETS as u64 {
        return nanoseconds as usize;
    }
    let exponent = u64::BITS - 1 - nanoseconds.leading_zeros();
    let shift = exponent - SUB_BUCKET_BITS;
    let sub_bucket = (nanoseconds >> shift) as usize - SUB_BUCKETS;
    SUB_BUCKETS + shift as usize * SUB_BUCKETS + sub_bucket
}

fn bucket_upper_bound(index: usize) -> u64 {
    if index < SUB_BUCKETS {
        return index as u64;
    }
    let logarithmic_index = index - SUB_BUCKETS;
    let shift = logarithmic_index / SUB_BUCKETS;
    let sub_bucket = logarithmic_index % SUB_BUCKETS;
    let lower_bound = ((SUB_BUCKETS + sub_bucket) as u64) << shift;
    let width = 1_u64 << shift;
    lower_bound.saturating_add(width - 1)
}
