use crate::payload::HEADER_BYTES;
use clap::{Arg, ArgAction, ArgMatches, Command, error::ErrorKind, value_parser};
use std::ffi::OsString;
use std::num::{NonZeroU64, NonZeroUsize};
use std::time::Duration;

const MAX_PAYLOAD_BYTES: usize = 60 * 1024;
const MAX_RATE_PER_PUBLISHER: u64 = 1_000_000_000;
const CONNECTION_SLOTS_PER_CHURN_WORKER: usize = 2;
const MAX_UNRELIABLE_TRACKING_MIB: u128 = 256;
const MAX_UNRELIABLE_TRACKING_BYTES: u128 = MAX_UNRELIABLE_TRACKING_MIB * 1024 * 1024;

pub struct Config {
    pub publishers: usize,
    pub topics: usize,
    pub subscribers_per_topic: usize,
    pub slow_subscribers: usize,
    pub payload_bytes: usize,
    pub unreliable_percent: u8,
    pub rate_per_publisher: u64,
    pub burst: usize,
    pub duration: Duration,
    pub warmup: Duration,
    pub drain_timeout: Duration,
    pub workers: NonZeroUsize,
    pub isolated_server: bool,
    pub server_workers: NonZeroUsize,
    pub command_capacity: NonZeroUsize,
    pub mailbox_capacity: NonZeroUsize,
    pub delivery_batch_size: NonZeroUsize,
    pub terminal: bool,
    pub churn_clients: usize,
    pub churn_interval: Duration,
}

impl Config {
    pub fn try_parse_from(
        arguments: impl IntoIterator<Item = impl Into<OsString> + Clone>,
    ) -> Result<Self, clap::Error> {
        let matches = command().try_get_matches_from(arguments)?;
        let workers = value(&matches, "workers");
        let config = Self {
            publishers: value::<NonZeroUsize>(&matches, "publishers").get(),
            topics: value::<NonZeroUsize>(&matches, "topics").get(),
            subscribers_per_topic: value::<NonZeroUsize>(&matches, "subscribers-per-topic").get(),
            slow_subscribers: value(&matches, "slow-subscribers"),
            payload_bytes: value::<NonZeroUsize>(&matches, "payload-bytes").get(),
            unreliable_percent: value(&matches, "unreliable-percent"),
            rate_per_publisher: value::<NonZeroU64>(&matches, "rate").get(),
            burst: value::<NonZeroUsize>(&matches, "burst").get(),
            duration: Duration::from_secs(value::<NonZeroU64>(&matches, "duration-secs").get()),
            warmup: Duration::from_secs(value(&matches, "warmup-secs")),
            drain_timeout: Duration::from_secs(
                value::<NonZeroU64>(&matches, "drain-timeout-secs").get(),
            ),
            workers,
            isolated_server: matches.get_flag("isolated-server"),
            server_workers: matches
                .get_one::<NonZeroUsize>("server-workers")
                .copied()
                .unwrap_or(workers),
            command_capacity: value(&matches, "command-capacity"),
            mailbox_capacity: value(&matches, "mailbox-capacity"),
            delivery_batch_size: value(&matches, "delivery-batch-size"),
            terminal: matches.get_flag("terminal"),
            churn_clients: value(&matches, "churn-clients"),
            churn_interval: Duration::from_millis(
                value::<NonZeroU64>(&matches, "churn-interval-ms").get(),
            ),
        };
        config.validate()?;
        Ok(config)
    }

    pub fn healthy_subscribers(&self) -> usize {
        self.topics * self.subscribers_per_topic
    }

    pub fn total_connections(&self) -> usize {
        self.publishers + self.healthy_subscribers() + self.slow_subscribers
    }

    pub fn connection_budget(&self) -> usize {
        self.total_connections() + self.churn_clients * CONNECTION_SLOTS_PER_CHURN_WORKER
    }

    fn validate(&self) -> Result<(), clap::Error> {
        self.validate_topology()?;
        self.validate_payload_size()?;
        self.validate_slow_profile()?;
        self.validate_churn_interval()?;
        self.validate_schedule()
    }

    fn validate_topology(&self) -> Result<(), clap::Error> {
        if self.publishers < self.topics {
            return Err(invalid("--publishers must be at least --topics"));
        }
        if u32::try_from(self.topics).is_err() {
            return Err(invalid("--topics must fit the protocol's u32 topic IDs"));
        }
        self.validate_connection_budget()
    }

    fn validate_slow_profile(&self) -> Result<(), clap::Error> {
        if self.unreliable_percent != 0 && self.slow_subscribers != 0 {
            return Err(invalid(
                "--slow-subscribers requires --unreliable-percent 0",
            ));
        }
        Ok(())
    }

    fn validate_connection_budget(&self) -> Result<(), clap::Error> {
        let initial_connections = self
            .topics
            .checked_mul(self.subscribers_per_topic)
            .and_then(|subscribers| self.publishers.checked_add(subscribers))
            .and_then(|connections| connections.checked_add(self.slow_subscribers))
            .ok_or_else(|| invalid("the total connection count is too large"))?;
        self.churn_clients
            .checked_mul(CONNECTION_SLOTS_PER_CHURN_WORKER)
            .and_then(|connections| initial_connections.checked_add(connections))
            .ok_or_else(|| invalid("the connection budget including churn is too large"))?;
        Ok(())
    }

    fn validate_churn_interval(&self) -> Result<(), clap::Error> {
        if self.churn_interval.as_nanos() > u128::from(u64::MAX) {
            return Err(invalid(
                "the churn interval exceeds the u64 nanosecond timestamp range",
            ));
        }
        Ok(())
    }

    fn validate_payload_size(&self) -> Result<(), clap::Error> {
        if !(HEADER_BYTES..=MAX_PAYLOAD_BYTES).contains(&self.payload_bytes) {
            return Err(invalid(format!(
                "--payload-bytes must be between {HEADER_BYTES} and {MAX_PAYLOAD_BYTES}"
            )));
        }
        Ok(())
    }

    fn validate_schedule(&self) -> Result<(), clap::Error> {
        if self.rate_per_publisher > MAX_RATE_PER_PUBLISHER {
            return Err(invalid(
                "--rate cannot exceed one billion messages per second",
            ));
        }
        let publishing = self
            .warmup
            .checked_add(self.duration)
            .ok_or_else(|| invalid("the combined publishing duration is too large"))?;
        let total = publishing
            .checked_add(self.drain_timeout)
            .ok_or_else(|| invalid("the combined phase duration is too large"))?;
        if total.as_nanos() > u128::from(u64::MAX) {
            return Err(invalid(
                "the combined phases exceed the u64 nanosecond timestamp range",
            ));
        }
        self.validate_report_counts(publishing)?;
        self.validate_tracking_budget(publishing)
    }

    fn validate_tracking_budget(&self, publishing: Duration) -> Result<(), clap::Error> {
        if self.unreliable_percent == 0 {
            return Ok(());
        }
        let sequences = u128::from(publishing.as_secs()) * u128::from(self.rate_per_publisher);
        let bitset_bytes = sequences.div_ceil(u128::from(u64::BITS))
            * size_of::<u64>() as u128
            * self.publishers as u128
            * self.subscribers_per_topic as u128;
        let entries = self.publishers as u128 * self.healthy_subscribers() as u128;
        let entry_bytes = size_of::<Vec<u64>>() + 2 * size_of::<u64>();
        let bytes = bitset_bytes.saturating_add(entries.saturating_mul(entry_bytes as u128));
        if bytes > MAX_UNRELIABLE_TRACKING_BYTES {
            return Err(invalid(format!(
                "unreliable tracking exceeds its {MAX_UNRELIABLE_TRACKING_MIB} MiB budget; reduce rate, duration or fanout",
            )));
        }
        Ok(())
    }

    fn validate_report_counts(&self, publishing: Duration) -> Result<(), clap::Error> {
        self.validate_measured_publications(publishing)?;
        let publishers = u64::try_from(self.publishers)
            .map_err(|_| invalid("the publisher count exceeds the report counter range"))?;
        let publications = publishing
            .as_secs()
            .checked_mul(self.rate_per_publisher)
            .and_then(|per_publisher| per_publisher.checked_mul(publishers))
            .ok_or_else(|| {
                invalid("the planned publication count exceeds the u64 report counter")
            })?;
        let subscribers = u64::try_from(self.subscribers_per_topic)
            .map_err(|_| invalid("the subscriber count exceeds the report counter range"))?;
        publications
            .checked_mul(subscribers)
            .ok_or_else(|| invalid("the expected delivery count exceeds the u64 report counter"))?;
        Ok(())
    }

    fn validate_measured_publications(&self, publishing: Duration) -> Result<(), clap::Error> {
        let rate = u128::from(self.rate_per_publisher);
        let burst = self.burst as u128;
        let first_measured = (u128::from(self.warmup.as_secs()) * rate).div_ceil(burst) * burst;
        if first_measured >= u128::from(publishing.as_secs()) * rate {
            return Err(invalid(
                "--burst and --warmup-secs leave no measured publications",
            ));
        }
        Ok(())
    }
}

fn command() -> Command {
    Command::new("quic-load")
        .about("Measure loopback QUIC publish/subscribe workloads")
        .args(workload_arguments())
        .args(schedule_arguments())
        .args(runtime_arguments())
        .args(activity_arguments())
        .arg(
            Arg::new("bench")
                .long("bench")
                .hide(true)
                .action(ArgAction::SetTrue),
        )
}

fn workload_arguments() -> [Arg; 6] {
    [
        positive_count(
            "publishers",
            "4",
            "Publishing clients, distributed across topics",
        ),
        positive_count("topics", "2", "Topics with at least one publisher each"),
        positive_count(
            "subscribers-per-topic",
            "8",
            "Healthy receiving clients for each topic",
        ),
        Arg::new("slow-subscribers")
            .long("slow-subscribers")
            .value_name("COUNT")
            .value_parser(value_parser!(usize))
            .default_value("0")
            .help("Additional non-reading clients, distributed across topics"),
        positive_count(
            "payload-bytes",
            "128",
            "Payload size including the 32-byte header; maximum 60 KiB",
        )
        .value_name("BYTES"),
        Arg::new("unreliable-percent")
            .long("unreliable-percent")
            .value_name("PERCENT")
            .value_parser(value_parser!(u8).range(0..=100))
            .default_value("0")
            .help("Locally submitted datagrams without ACK, deterministically mixed with reliable publications"),
    ]
}

fn schedule_arguments() -> [Arg; 5] {
    [
        Arg::new("rate")
            .long("rate")
            .value_name("MESSAGES_PER_SECOND")
            .value_parser(value_parser!(NonZeroU64))
            .default_value("100")
            .help("Offered messages per second per publisher; at most one billion"),
        positive_count(
            "burst",
            "1",
            "Messages offered together at each scheduled instant",
        ),
        positive_seconds("duration-secs", "10", "Measured phase duration"),
        Arg::new("warmup-secs")
            .long("warmup-secs")
            .value_name("SECONDS")
            .value_parser(value_parser!(u64))
            .default_value("2")
            .help("Warmup duration; zero skips warmup"),
        positive_seconds(
            "drain-timeout-secs",
            "3",
            "Maximum time to receive outstanding deliveries",
        ),
    ]
}

fn runtime_arguments() -> [Arg; 6] {
    [
        positive_count(
            "workers",
            "4",
            "Harness Tokio worker threads; shared with an in-process server",
        ),
        positive_count("command-capacity", "1024", "Pending broker commands"),
        positive_count("mailbox-capacity", "256", "Pending messages per client"),
        positive_count(
            "delivery-batch-size",
            "16",
            "Messages taken from each client mailbox per broker command",
        ),
        Arg::new("isolated-server")
            .long("isolated-server")
            .action(ArgAction::SetTrue)
            .help("Run the production server in a separate process"),
        Arg::new("server-workers")
            .long("server-workers")
            .value_name("COUNT")
            .value_parser(value_parser!(NonZeroUsize))
            .requires("isolated-server")
            .help("Isolated server Tokio workers; defaults to --workers"),
    ]
}

fn activity_arguments() -> [Arg; 3] {
    [
        Arg::new("terminal")
            .long("terminal")
            .action(ArgAction::SetTrue)
            .help("Print live activity and a terminal summary instead of CSV"),
        Arg::new("churn-clients")
            .long("churn-clients")
            .value_name("COUNT")
            .value_parser(value_parser!(usize))
            .default_value("0")
            .help("Concurrent workers repeatedly connecting and disconnecting clients"),
        Arg::new("churn-interval-ms")
            .long("churn-interval-ms")
            .value_name("MILLISECONDS")
            .value_parser(value_parser!(NonZeroU64))
            .default_value("250")
            .help("Delay between connection cycles for each churn worker"),
    ]
}

fn positive_count(name: &'static str, default: &'static str, help: &'static str) -> Arg {
    Arg::new(name)
        .long(name)
        .value_name("COUNT")
        .value_parser(value_parser!(NonZeroUsize))
        .default_value(default)
        .help(help)
}

fn positive_seconds(name: &'static str, default: &'static str, help: &'static str) -> Arg {
    Arg::new(name)
        .long(name)
        .value_name("SECONDS")
        .value_parser(value_parser!(NonZeroU64))
        .default_value(default)
        .help(help)
}

fn value<T: Clone + Send + Sync + 'static>(matches: &ArgMatches, name: &str) -> T {
    matches
        .get_one::<T>(name)
        .expect("argument defaults and values are validated")
        .clone()
}

fn invalid(message: impl Into<String>) -> clap::Error {
    command().error(ErrorKind::ValueValidation, message.into())
}
