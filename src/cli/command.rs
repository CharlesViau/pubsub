use super::{defaults, environment};
use ::relay::{
    ConnectionLimits, DEFAULT_DELIVERY_BATCH_SIZE, DEFAULT_MAX_TOPICS, QuicServerConfig,
    RequestTimeouts,
};
use clap::builder::BoolishValueParser;
use clap::{Arg, ArgAction, Command, value_parser};
use std::net::SocketAddr;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::path::PathBuf;

/// Separates the values of a setting that takes several, in one variable or
/// after one flag.
const LIST_SEPARATOR: char = ',';

pub(crate) fn server_command() -> Command {
    Command::new("pubsub")
        .version(env!("CARGO_PKG_VERSION"))
        .about("Run the QUIC publish/subscribe server")
        .after_help(
            "Every option can also be set as an environment variable: --max-topics is read from \
             PUBSUB_MAX_TOPICS. A .env file in the working directory fills in the variables that \
             are not set. An option wins over a variable, and a variable over the file.",
        )
        .args(connection_arguments())
        .args(authentication_arguments())
        .args(runtime_arguments())
        .args(capacity_arguments())
        .args(connection_budget_arguments())
        .args(request_timeout_arguments())
        .args(liveness_arguments())
        .args(player_limit_arguments())
        .args(observability_arguments())
        .mut_args(environment::also_read_from)
}

fn observability_arguments() -> [Arg; 2] {
    [
        Arg::new("log-level")
            .long("log-level")
            .value_name("LEVEL")
            .value_parser(value_parser!(tracing::Level))
            .default_value(defaults::LOG_LEVEL)
            .help(
                "Most verbose level written to standard error: error, warn, info, debug or trace",
            ),
        Arg::new("stats-interval-secs")
            .long("stats-interval-secs")
            .value_name("SECONDS")
            .value_parser(value_parser!(u64))
            .default_value(defaults::STATS_INTERVAL_SECS.to_string())
            .help("How often to log the relay's running totals; 0 disables the report"),
    ]
}

fn liveness_arguments() -> [Arg; 2] {
    [
        timeout_argument(
            "keep-alive-secs",
            defaults::keep_alive_secs().to_string(),
            "Silence after which the server pings a connection; must be below the idle timeout",
        ),
        timeout_argument(
            "idle-timeout-secs",
            defaults::IDLE_TIMEOUT_SECS.to_string(),
            "Silence after which a connection is considered lost",
        ),
    ]
}

fn player_limit_arguments() -> [Arg; 2] {
    [
        Arg::new("player-publish-rate")
            .long("player-publish-rate")
            .value_name("PER_SECOND")
            .value_parser(value_parser!(NonZeroU32))
            .help("Publications per second each player may submit; unlimited when omitted"),
        Arg::new("player-publish-burst")
            .long("player-publish-burst")
            .value_name("COUNT")
            .value_parser(value_parser!(NonZeroU32))
            .requires("player-publish-rate")
            .help("Publications a player may submit at once; defaults to the per-second rate"),
    ]
}

fn authentication_arguments() -> [Arg; 3] {
    [
        Arg::new("oidc-issuer")
            .long("oidc-issuer")
            .value_name("URL")
            .requires("oidc-audience")
            .help("Trusted OpenID Connect issuer for player access tokens"),
        Arg::new("oidc-audience")
            .long("oidc-audience")
            .value_name("AUDIENCE")
            .requires("oidc-issuer")
            .help("Access-token audience identifying this pub/sub service"),
        Arg::new("oidc-allow-loopback-http")
            .long("oidc-allow-loopback-http")
            .action(ArgAction::SetTrue)
            .value_parser(BoolishValueParser::new())
            .help("Allow HTTP to a loopback identity provider for local development; needs --oidc-issuer"),
    ]
}

fn connection_arguments() -> [Arg; 5] {
    [
        Arg::new("bind")
            .long("bind")
            .value_name("ADDRESS")
            .value_parser(value_parser!(SocketAddr))
            .default_value(defaults::BIND_ADDRESS)
            .help("Local UDP address to listen on"),
        pem_file("cert", "PEM certificate chain presented to clients"),
        pem_file("key", "PEM private key matching the certificate"),
        pem_file(
            "service-ca",
            "PEM certificate authorities trusted to authenticate services",
        )
        .required(false),
        Arg::new("topic")
            .long("topic")
            .value_name("ID")
            .action(ArgAction::Append)
            .value_delimiter(LIST_SEPARATOR)
            .value_parser(value_parser!(u32))
            .help("Register a topic at startup; repeat, or separate identifiers with commas, for more. Services can also create topics at runtime"),
    ]
}

fn runtime_arguments() -> [Arg; 2] {
    [
        Arg::new("workers")
            .long("workers")
            .value_name("COUNT")
            .value_parser(value_parser!(NonZeroUsize))
            .help("Tokio worker threads; defaults to available CPU parallelism"),
        timeout_argument(
            "shutdown-timeout-secs",
            defaults::SHUTDOWN_TIMEOUT_SECS.to_string(),
            "Maximum time for session cleanup and QUIC closure",
        ),
    ]
}

fn pem_file(name: &'static str, help: &'static str) -> Arg {
    Arg::new(name)
        .long(name)
        .value_name("PATH")
        .required(true)
        .value_parser(value_parser!(PathBuf))
        .help(help)
}

fn capacity_arguments() -> [Arg; 11] {
    // Defaults come from the relay itself, so the two cannot drift apart.
    let relay = QuicServerConfig::default();
    [
        capacity(
            "max-pending-connections",
            defaults::MAX_PENDING_CONNECTIONS.to_string(),
            "Connections that may be handshaking or waiting to authenticate at once",
        ),
        capacity(
            "reliable-lanes",
            defaults::RELIABLE_LANES.to_string(),
            "Streams each client's reliable deliveries are spread over by topic. Order holds within a topic; 1 also keeps order across topics but lets one lost packet delay them all",
        ),
        capacity(
            "service-mailbox-capacity",
            defaults::SERVICE_MAILBOX_CAPACITY.to_string(),
            "Pending messages per service; should exceed --max-connections so a presence snapshot fits",
        ),
        capacity(
            "max-topics",
            DEFAULT_MAX_TOPICS.to_string(),
            "Topics that may exist at once, including those created at runtime",
        ),
        capacity(
            "command-capacity",
            relay.command_capacity.to_string(),
            "Pending broker commands",
        ),
        capacity(
            "mailbox-capacity",
            relay.client_mailbox_capacity.to_string(),
            "Pending messages per client",
        ),
        capacity(
            "topic-capacity",
            defaults::topic_capacity().to_string(),
            "Pending messages per topic for manual dispatch; network publications dispatch immediately",
        ),
        capacity(
            "max-connections",
            relay.max_connections.to_string(),
            "Concurrent connections, including handshakes",
        ),
        capacity(
            "delivery-cache-capacity",
            relay.encoded_delivery_capacity.to_string(),
            "Ignored: each message now carries its own encoded frame. Kept so existing commands keep working",
        ),
        capacity(
            "max-frame-bytes",
            communication::MessageLimits::default()
                .max_message_bytes()
                .to_string(),
            "Maximum complete protocol frame size in bytes",
        )
        .value_name("BYTES"),
        capacity(
            "delivery-batch-size",
            DEFAULT_DELIVERY_BATCH_SIZE.to_string(),
            "Maximum messages retrieved together for one client delivery batch",
        ),
    ]
}

fn connection_budget_arguments() -> [Arg; 3] {
    let limits = ConnectionLimits::default();
    [
        capacity(
            "receive-window-bytes",
            limits.receive_window_bytes.to_string(),
            "QUIC receive budget per connection; must fit the maximum frame",
        )
        .value_name("BYTES"),
        capacity(
            "send-window-bytes",
            limits.send_window_bytes.to_string(),
            "QUIC send budget per connection; must fit the maximum frame",
        )
        .value_name("BYTES"),
        capacity(
            "datagram-receive-buffer-bytes",
            limits.datagram_receive_buffer_bytes.to_string(),
            "Buffered incoming publication datagrams per connection; overflow drops datagrams",
        )
        .value_name("BYTES"),
    ]
}

fn request_timeout_arguments() -> [Arg; 2] {
    let timeouts = RequestTimeouts::default();
    [
        timeout_argument(
            "first-request-timeout-secs",
            timeouts.first_request.as_secs().to_string(),
            "Time for an unauthenticated player to open its request stream and authenticate",
        ),
        timeout_argument(
            "frame-completion-timeout-secs",
            timeouts.frame_completion.as_secs().to_string(),
            "Time to finish a started request frame; idle subscribers remain connected",
        ),
    ]
}

fn timeout_argument(
    name: &'static str,
    default: impl Into<clap::builder::OsStr>,
    help: &'static str,
) -> Arg {
    Arg::new(name)
        .long(name)
        .value_name("SECONDS")
        .value_parser(value_parser!(NonZeroU64))
        .default_value(default)
        .help(help)
}

fn capacity(
    name: &'static str,
    default: impl Into<clap::builder::OsStr>,
    help: &'static str,
) -> Arg {
    Arg::new(name)
        .long(name)
        .value_name("COUNT")
        .value_parser(value_parser!(NonZeroUsize))
        .default_value(default)
        .help(help)
}
