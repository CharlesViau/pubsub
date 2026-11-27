use crate::cli::ServerOptions;
use ::relay::QuicServer;
use communication::quic::tls::{client_config_from_pem, server_config_from_pem};
use communication::{RelayConnection, RelayConnectionConfig};
use std::ffi::OsString;
use std::future::Future;
use std::time::Duration;
use tls_fixtures::SelfSignedIdentity;

pub const A_TOPIC: &str = "41";
pub const SERVICE_CA_FILE: &str = "service-ca.pem";
pub const OIDC_ISSUER: &str = "https://identity.example.test/realms/game";
pub const OIDC_AUDIENCE: &str = "pubsub";
pub const LOOPBACK_OIDC_ISSUER: &str = "http://127.0.0.1:8080/realms/game";
pub const ANOTHER_TOPIC: &str = "73";
pub const SERVER_ADDRESS: &str = "127.0.0.1:0";
pub const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
pub const CUSTOM_LIMITS: [(&str, usize); 10] = [
    ("--command-capacity", 11),
    ("--mailbox-capacity", 13),
    ("--max-connections", 17),
    ("--delivery-cache-capacity", 19),
    ("--max-frame-bytes", 4096),
    ("--topic-capacity", 23),
    ("--delivery-batch-size", 3),
    ("--receive-window-bytes", 8192),
    ("--send-window-bytes", 16384),
    ("--datagram-receive-buffer-bytes", 32768),
];
pub const AN_OPTION: &str = "max-topics";
pub const THE_VARIABLE_OF_THAT_OPTION: &str = "PUBSUB_MAX_TOPICS";
/// What the name of every variable the server reads starts with.
const VARIABLE_PREFIX: &str = "PUBSUB_";
pub const CUSTOM_WORKERS: usize = 2;
pub const CUSTOM_SHUTDOWN_SECS: u64 = 7;
pub const CUSTOM_FIRST_REQUEST_SECS: u64 = 3;
pub const CUSTOM_FRAME_COMPLETION_SECS: u64 = 2;
const OPERATION_TIMEOUT: Duration = Duration::from_secs(10);
const SERVER_NAME: &str = "localhost";

pub async fn a_connected_server() -> (QuicServer, RelayConnection) {
    let identity = SelfSignedIdentity::generate(SERVER_NAME).unwrap();
    let tls = server_config_from_pem(
        identity.certificate.as_bytes(),
        identity.private_key.as_bytes(),
    )
    .unwrap();
    let options = server_arguments().parse().unwrap();
    let server = QuicServer::bind(options.address, tls, options.server).unwrap();
    let config = RelayConnectionConfig::new(
        server.local_addr().unwrap(),
        SERVER_NAME,
        client_config_from_pem(identity.certificate.as_bytes()).unwrap(),
    );
    let client = complete(RelayConnection::connect(config)).await.unwrap();
    (server, client)
}

pub async fn complete<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .expect("server operation completed")
}

pub fn server_arguments() -> ServerArguments {
    ServerArguments {
        arguments: [
            "pubsub",
            "--cert",
            "server.pem",
            "--key",
            "server-key.pem",
            "--topic",
            A_TOPIC,
            "--bind",
            SERVER_ADDRESS,
        ]
        .map(OsString::from)
        .into(),
    }
}

pub struct ServerArguments {
    arguments: Vec<OsString>,
}

impl ServerArguments {
    pub fn with_flag(mut self, name: &str) -> Self {
        self.arguments.push(name.into());
        self
    }

    pub fn with_option(mut self, name: &str, value: &str) -> Self {
        self.arguments.extend([name.into(), value.into()]);
        self
    }

    pub fn without_option(mut self, name: &str) -> Self {
        let position = self
            .arguments
            .iter()
            .position(|argument| argument == name)
            .unwrap();
        self.arguments.drain(position..=position + 1);
        self
    }

    pub fn parse(self) -> Result<ServerOptions, clap::Error> {
        assert_no_setting_comes_from_the_environment();
        ServerOptions::try_parse_from(self.arguments)
    }
}

/// These tests give every setting as an argument. A variable left in the
/// environment that runs them would change what is parsed, so it is refused
/// by name instead of failing tests that have nothing to do with it.
fn assert_no_setting_comes_from_the_environment() {
    let inherited: Vec<String> = std::env::vars_os()
        .filter_map(|(name, _)| name.into_string().ok())
        .filter(|name| name.starts_with(VARIABLE_PREFIX))
        .collect();
    assert!(
        inherited.is_empty(),
        "unset {inherited:?} before running these tests"
    );
}
