use super::command::server_command;
use ::relay::{
    ConnectionLimits, PublishRateLimit, QuicServerConfig, RelayLimits, RequestTimeouts, TopicConfig,
};
use broker::TopicId;
use clap::{ArgMatches, error::ErrorKind};
use communication::MessageLimits;
use oidc::OidcConfig;
use std::ffi::OsString;
use std::net::SocketAddr;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::time::{Duration, Instant};

pub(crate) struct ServerOptions {
    pub address: SocketAddr,
    pub certificate: PathBuf,
    pub private_key: PathBuf,
    pub service_ca: Option<PathBuf>,
    pub oidc: Option<OidcConfig>,
    pub worker_threads: Option<NonZeroUsize>,
    pub shutdown_timeout: Duration,
    pub log_level: tracing::Level,
    pub stats_interval: Option<Duration>,
    pub server: QuicServerConfig,
}

impl ServerOptions {
    pub fn try_parse_from(
        arguments: impl IntoIterator<Item = impl Into<OsString> + Clone>,
    ) -> Result<Self, clap::Error> {
        let matches = server_command().try_get_matches_from(arguments)?;
        Ok(Self {
            address: value(&matches, "bind"),
            certificate: value(&matches, "cert"),
            private_key: value(&matches, "key"),
            service_ca: matches.get_one("service-ca").cloned(),
            oidc: oidc_config(&matches)?,
            worker_threads: matches.get_one("workers").copied(),
            shutdown_timeout: shutdown_timeout(&matches)?,
            log_level: value(&matches, "log-level"),
            stats_interval: stats_interval(&matches),
            server: server_config(&matches)?,
        })
    }
}

fn oidc_config(matches: &ArgMatches) -> Result<Option<OidcConfig>, clap::Error> {
    let allow_loopback_http = matches.get_flag("oidc-allow-loopback-http");
    let Some(issuer) = matches.get_one::<String>("oidc-issuer") else {
        return loopback_http_without_an_issuer(allow_loopback_http).map(|()| None);
    };
    let mut config = OidcConfig::new(issuer, value::<String>(matches, "oidc-audience"));
    config.allow_loopback_http = allow_loopback_http;
    Ok(Some(config))
}

/// Refuses loopback HTTP when there is no issuer to reach over it.
///
/// Checked here rather than declared on the option: a variable set to
/// `false` is still a variable that is set, and must not ask for an issuer.
fn loopback_http_without_an_issuer(allowed: bool) -> Result<(), clap::Error> {
    if allowed {
        return Err(server_command().error(
            ErrorKind::MissingRequiredArgument,
            "--oidc-allow-loopback-http needs --oidc-issuer",
        ));
    }
    Ok(())
}

fn server_config(matches: &ArgMatches) -> Result<QuicServerConfig, clap::Error> {
    let config = QuicServerConfig {
        limits: RelayLimits {
            max_topics: value(matches, "max-topics"),
            service_mailbox_capacity: Some(value(matches, "service-mailbox-capacity")),
            player_publish_rate: player_publish_rate(matches),
            reliable_lanes: value(matches, "reliable-lanes"),
            max_pending_connections: Some(value(matches, "max-pending-connections")),
        },
        authentication: None,
        delivery_batch_size: value(matches, "delivery-batch-size"),
        connection_limits: ConnectionLimits {
            receive_window_bytes: value(matches, "receive-window-bytes"),
            send_window_bytes: value(matches, "send-window-bytes"),
            datagram_receive_buffer_bytes: value(matches, "datagram-receive-buffer-bytes"),
            keep_alive_interval: Some(duration(matches, "keep-alive-secs")),
            idle_timeout: Some(duration(matches, "idle-timeout-secs")),
        },
        request_timeouts: RequestTimeouts {
            first_request: duration(matches, "first-request-timeout-secs"),
            frame_completion: duration(matches, "frame-completion-timeout-secs"),
        },
        command_capacity: value(matches, "command-capacity"),
        client_mailbox_capacity: value(matches, "mailbox-capacity"),
        max_connections: value(matches, "max-connections"),
        encoded_delivery_capacity: value(matches, "delivery-cache-capacity"),
        message_limits: MessageLimits::new(value(matches, "max-frame-bytes")),
        topics: registered_topics(matches),
    };
    config
        .validate()
        .map_err(|error| server_command().error(ErrorKind::ValueValidation, error.to_string()))?;
    Ok(config)
}

fn stats_interval(matches: &ArgMatches) -> Option<Duration> {
    let seconds = value::<u64>(matches, "stats-interval-secs");
    (seconds != 0).then(|| Duration::from_secs(seconds))
}

fn player_publish_rate(matches: &ArgMatches) -> Option<PublishRateLimit> {
    let per_second = *matches.get_one::<NonZeroU32>("player-publish-rate")?;
    Some(PublishRateLimit {
        per_second,
        burst: matches
            .get_one::<NonZeroU32>("player-publish-burst")
            .copied()
            .unwrap_or(per_second),
    })
}

fn registered_topics(matches: &ArgMatches) -> Vec<TopicConfig> {
    matches
        .get_many::<u32>("topic")
        .into_iter()
        .flatten()
        .map(|&topic_id| TopicConfig {
            topic_id: TopicId(topic_id),
            max_pending_messages: value(matches, "topic-capacity"),
        })
        .collect()
}

fn shutdown_timeout(matches: &ArgMatches) -> Result<Duration, clap::Error> {
    let timeout = duration(matches, "shutdown-timeout-secs");
    if Instant::now().checked_add(timeout).is_none() {
        return Err(server_command().error(
            ErrorKind::ValueValidation,
            "the shutdown timeout cannot be represented as a deadline",
        ));
    }
    Ok(timeout)
}

fn duration(matches: &ArgMatches, name: &str) -> Duration {
    Duration::from_secs(value::<NonZeroU64>(matches, name).get())
}

fn value<T: Clone + Send + Sync + 'static>(matches: &ArgMatches, name: &str) -> T {
    matches
        .get_one::<T>(name)
        .expect("required arguments and defaults are validated")
        .clone()
}
