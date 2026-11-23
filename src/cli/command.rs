use ::relay::{ConnectionLimits, DEFAULT_DELIVERY_BATCH_SIZE, RequestTimeouts};
use clap::{Arg, ArgAction, Command, value_parser};
use std::net::SocketAddr;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::PathBuf;

const DEFAULT_BIND_ADDRESS: &str = "127.0.0.1:5000";
const DEFAULT_COMMAND_CAPACITY: &str = "256";
const DEFAULT_MAILBOX_CAPACITY: &str = "256";
const DEFAULT_TOPIC_CAPACITY: &str = "256";
const DEFAULT_MAX_CONNECTIONS: &str = "1024";
const DEFAULT_DELIVERY_CACHE_CAPACITY: &str = "1024";
const DEFAULT_SHUTDOWN_TIMEOUT_SECS: &str = "10";

pub(super) fn server_command() -> Command {
    Command::new("pubsub")
        .version(env!("CARGO_PKG_VERSION"))
        .about("Run the QUIC publish/subscribe server")
        .args(connection_arguments())
        .args(authentication_arguments())
        .args(runtime_arguments())
        .args(capacity_arguments())
        .args(connection_budget_arguments())
        .args(request_timeout_arguments())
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
            .requires("oidc-issuer")
            .help("Allow HTTP to a loopback identity provider for local development"),
    ]
}

fn connection_arguments() -> [Arg; 5] {
    [
        Arg::new("bind")
            .long("bind")
            .value_name("ADDRESS")
            .value_parser(value_parser!(SocketAddr))
            .default_value(DEFAULT_BIND_ADDRESS)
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
            .required(true)
            .action(ArgAction::Append)
            .value_parser(value_parser!(u32))
            .help("Register a topic; repeat for additional topics"),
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
            DEFAULT_SHUTDOWN_TIMEOUT_SECS,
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

fn capacity_arguments() -> [Arg; 7] {
    [
        capacity(
            "command-capacity",
            DEFAULT_COMMAND_CAPACITY,
            "Pending broker commands",
        ),
        capacity(
            "mailbox-capacity",
            DEFAULT_MAILBOX_CAPACITY,
            "Pending messages per client",
        ),
        capacity(
            "topic-capacity",
            DEFAULT_TOPIC_CAPACITY,
            "Pending messages per topic for manual dispatch; network publications dispatch immediately",
        ),
        capacity(
            "max-connections",
            DEFAULT_MAX_CONNECTIONS,
            "Concurrent connections, including handshakes",
        ),
        capacity(
            "delivery-cache-capacity",
            DEFAULT_DELIVERY_CACHE_CAPACITY,
            "Shared encoded deliveries retained",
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
    let defaults = ConnectionLimits::default();
    [
        capacity(
            "receive-window-bytes",
            defaults.receive_window_bytes.to_string(),
            "QUIC receive budget per connection; must fit the maximum frame",
        )
        .value_name("BYTES"),
        capacity(
            "send-window-bytes",
            defaults.send_window_bytes.to_string(),
            "QUIC send budget per connection; must fit the maximum frame",
        )
        .value_name("BYTES"),
        capacity(
            "datagram-receive-buffer-bytes",
            defaults.datagram_receive_buffer_bytes.to_string(),
            "Buffered incoming publication datagrams per connection; overflow drops datagrams",
        )
        .value_name("BYTES"),
    ]
}

fn request_timeout_arguments() -> [Arg; 2] {
    let defaults = RequestTimeouts::default();
    [
        timeout_argument(
            "first-request-timeout-secs",
            defaults.first_request.as_secs().to_string(),
            "Time for an unauthenticated player to open its request stream and authenticate",
        ),
        timeout_argument(
            "frame-completion-timeout-secs",
            defaults.frame_completion.as_secs().to_string(),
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
