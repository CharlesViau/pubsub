use crate::config::Config;
use std::ffi::OsString;
use std::time::Duration;

pub const DEFAULT_TOTAL_CONNECTIONS: usize = 20;
pub const DEFAULT_HEALTHY_SUBSCRIBERS: usize = 16;
pub const MAXIMUM_PAYLOAD_BYTES: usize = 60 * 1024;
pub const MAXIMUM_RATE: u64 = 1_000_000_000;
pub const LARGE_PHASE_SECONDS: u64 = 6_000_000_000;
pub const DEFAULT_CHURN_INTERVAL: Duration = Duration::from_millis(250);
pub const CHURN_CLIENTS: usize = 3;
pub const CHURN_CONNECTION_BUDGET: usize = 26;
pub const CUSTOM_CHURN_INTERVAL_MILLIS: u64 = 125;

pub fn positive_options() -> [&'static str; 14] {
    [
        "--publishers",
        "--topics",
        "--subscribers-per-topic",
        "--payload-bytes",
        "--rate",
        "--burst",
        "--duration-secs",
        "--drain-timeout-secs",
        "--workers",
        "--command-capacity",
        "--mailbox-capacity",
        "--server-workers",
        "--delivery-batch-size",
        "--churn-interval-ms",
    ]
}

pub fn overflowing_churn_counts() -> [(&'static str, usize); 2] {
    [
        ("multiplying the churn slots", usize::MAX),
        ("adding the initial cohort", usize::MAX / 2),
    ]
}

pub fn benchmark_arguments() -> BenchmarkArguments {
    BenchmarkArguments {
        arguments: vec!["quic-load".into()],
    }
}

pub struct BenchmarkArguments {
    arguments: Vec<OsString>,
}

impl BenchmarkArguments {
    pub fn with_flag(mut self, name: &str) -> Self {
        self.arguments.push(name.into());
        self
    }

    pub fn with_option(mut self, name: &str, value: impl ToString) -> Self {
        self.arguments
            .extend([name.into(), value.to_string().into()]);
        self
    }

    pub fn with_cargo_bench_flag(mut self) -> Self {
        self.arguments.push("--bench".into());
        self
    }

    pub fn parse(self) -> Result<Config, clap::Error> {
        Config::try_parse_from(self.arguments)
    }
}
