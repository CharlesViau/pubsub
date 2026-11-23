use super::command::server_command;
use ::relay::{ConnectionLimits, QuicServerConfig, RequestTimeouts, TopicConfig};
use authentication::OidcConfig;
use broker::TopicId;
use clap::{ArgMatches, error::ErrorKind};
use communication::MessageLimits;
use std::ffi::OsString;
use std::net::SocketAddr;
use std::num::{NonZeroU64, NonZeroUsize};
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
            oidc: oidc_config(&matches),
            worker_threads: matches.get_one("workers").copied(),
            shutdown_timeout: shutdown_timeout(&matches)?,
            server: server_config(&matches)?,
        })
    }
}

fn oidc_config(matches: &ArgMatches) -> Option<OidcConfig> {
    let issuer = matches.get_one::<String>("oidc-issuer")?;
    let mut config = OidcConfig::new(issuer, value::<String>(matches, "oidc-audience"));
    config.allow_loopback_http = matches.get_flag("oidc-allow-loopback-http");
    Some(config)
}

fn server_config(matches: &ArgMatches) -> Result<QuicServerConfig, clap::Error> {
    let config = QuicServerConfig {
        authentication: None,
        delivery_batch_size: value(matches, "delivery-batch-size"),
        connection_limits: ConnectionLimits {
            receive_window_bytes: value(matches, "receive-window-bytes"),
            send_window_bytes: value(matches, "send-window-bytes"),
            datagram_receive_buffer_bytes: value(matches, "datagram-receive-buffer-bytes"),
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

fn registered_topics(matches: &ArgMatches) -> Vec<TopicConfig> {
    matches
        .get_many::<u32>("topic")
        .expect("topics are required")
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
