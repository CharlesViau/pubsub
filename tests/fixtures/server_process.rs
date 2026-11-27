#[path = "server_process/concurrency.rs"]
mod concurrency;

pub use concurrency::concurrent_payloads;

use communication::TopicId;
use communication::quic;
use communication::{RelayConnection, RelayConnectionConfig};
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Output, Stdio};
use std::time::Duration;
use tempfile::TempDir;
use tls_fixtures::SelfSignedIdentity;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

pub const LOOPBACK_ADDRESS: &str = "127.0.0.1:0";
/// What the name of every variable the server reads starts with.
const VARIABLE_PREFIX: &str = "PUBSUB_";
/// The file the server reads its variables from, in its working directory.
const SETTINGS_FILE: &str = ".env";
pub const CERTIFICATE_FILE: &str = "server.pem";
pub const PRIVATE_KEY_FILE: &str = "server-key.pem";
const SERVER_NAME: &str = "localhost";
const A_TOPIC: u32 = 41;
const ANOTHER_TOPIC: u32 = 73;
const WORKER_THREADS: &str = "2";
const OPERATION_TIMEOUT: Duration = Duration::from_secs(15);
const LISTENING_PREFIX: &str = "QUIC server listening on ";

pub fn a_topic() -> TopicId {
    TopicId(A_TOPIC)
}

pub fn another_topic() -> TopicId {
    TopicId(ANOTHER_TOPIC)
}

/// Both topics as one variable holds them.
pub fn both_topics_in_one_value() -> String {
    format!("{A_TOPIC},{ANOTHER_TOPIC}")
}

pub fn a_payload() -> &'static [u8] {
    b"a publication through the executable"
}

pub fn a_server_process() -> ServerProcessBuilder {
    let directory = tempfile::tempdir().unwrap();
    let SelfSignedIdentity {
        certificate,
        private_key,
    } = SelfSignedIdentity::generate(SERVER_NAME).unwrap();
    std::fs::write(directory.path().join(CERTIFICATE_FILE), &certificate).unwrap();
    std::fs::write(directory.path().join(PRIVATE_KEY_FILE), &private_key).unwrap();
    ServerProcessBuilder {
        directory,
        address: LOOPBACK_ADDRESS.parse().unwrap(),
        certificate: CERTIFICATE_FILE.into(),
        trusted_certificate: certificate,
        private_key,
        omitted_options: Vec::new(),
        added_options: Vec::new(),
        variables: Vec::new(),
    }
}

pub struct ServerProcessBuilder {
    directory: TempDir,
    address: SocketAddr,
    certificate: PathBuf,
    trusted_certificate: String,
    private_key: String,
    omitted_options: Vec<&'static str>,
    added_options: Vec<(&'static str, String)>,
    variables: Vec<(&'static str, String)>,
}

impl ServerProcessBuilder {
    pub fn without_certificate(mut self) -> Self {
        self.certificate = "missing/server.pem".into();
        self
    }

    pub fn with_invalid_private_key(self) -> Self {
        std::fs::write(self.directory.path().join("server-key.pem"), "invalid key").unwrap();
        self
    }

    pub fn with_address(mut self, address: SocketAddr) -> Self {
        self.address = address;
        self
    }

    /// Leaves out an option the server is otherwise started with.
    pub fn without_option(mut self, name: &'static str) -> Self {
        self.omitted_options.push(name);
        self
    }

    /// Adds an option to the command line, after the usual ones.
    pub fn with_option(mut self, name: &'static str, value: &str) -> Self {
        self.added_options.push((name, value.to_owned()));
        self
    }

    /// Sets a variable in the environment the server starts in.
    pub fn with_variable(mut self, name: &'static str, value: &str) -> Self {
        self.variables.push((name, value.to_owned()));
        self
    }

    /// Writes the settings file the server reads in its working directory.
    pub fn with_settings_file(self, contents: &str) -> Self {
        std::fs::write(self.directory.path().join(SETTINGS_FILE), contents).unwrap();
        self
    }

    fn spawn(&self) -> Child {
        let mut command = binary();
        command.current_dir(self.directory.path());
        for (name, value) in self.options() {
            command.arg(name).arg(value);
        }
        command.envs(self.variables.iter().cloned());
        command.spawn().unwrap()
    }

    /// The options of the command line: the usual ones that were not left
    /// out, then the added ones.
    fn options(&self) -> Vec<(&'static str, String)> {
        let usual = [
            ("--cert", self.certificate.display().to_string()),
            ("--key", PRIVATE_KEY_FILE.to_owned()),
            ("--service-ca", CERTIFICATE_FILE.to_owned()),
            ("--bind", self.address.to_string()),
            ("--topic", A_TOPIC.to_string()),
            ("--workers", WORKER_THREADS.to_owned()),
        ];
        usual
            .into_iter()
            .filter(|(name, _)| !self.omitted_options.contains(name))
            .chain(self.added_options.iter().cloned())
            .collect()
    }

    pub async fn output(&self) -> Output {
        complete(self.spawn().wait_with_output()).await.unwrap()
    }

    /// Whether the server gets as far as announcing that it listens.
    pub async fn starts_listening(&self) -> bool {
        let mut child = self.spawn();
        let mut announcements = BufReader::new(child.stdout.take().unwrap()).lines();
        let announced = matches!(
            complete(announcements.next_line()).await,
            Ok(Some(line)) if line.starts_with(LISTENING_PREFIX)
        );
        let _ = child.start_kill();
        let _ = complete(child.wait()).await;
        announced
    }

    pub async fn start(&self) -> ServerProcess {
        let mut child = self.spawn();
        let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
        let ready = complete(output.next_line())
            .await
            .unwrap()
            .expect("server printed its listening address");
        let address = ready
            .strip_prefix(LISTENING_PREFIX)
            .unwrap()
            .split(". Press")
            .next()
            .unwrap()
            .parse()
            .unwrap();
        println!(
            "[server] CLI process {} listening on {address}",
            child.id().expect("the server process is running")
        );
        ServerProcess {
            child,
            address,
            connection_config: quic::tls::client_config_with_identity_from_pem(
                self.trusted_certificate.as_bytes(),
                self.trusted_certificate.as_bytes(),
                self.private_key.as_bytes(),
            )
            .unwrap(),
            player_config: quic::tls::client_config_from_pem(self.trusted_certificate.as_bytes())
                .unwrap(),
        }
    }
}

pub struct ServerProcess {
    child: Child,
    address: SocketAddr,
    connection_config: quic::ClientConfig,
    player_config: quic::ClientConfig,
}

impl ServerProcess {
    pub async fn connect(&self) -> RelayConnection {
        self.connect_with_config(self.connection_config.clone())
            .await
    }

    pub async fn connect_player(&self) -> RelayConnection {
        self.connect_with_config(self.player_config.clone()).await
    }

    async fn connect_with_config(&self, config: quic::ClientConfig) -> RelayConnection {
        complete(RelayConnection::connect(RelayConnectionConfig::new(
            self.address,
            SERVER_NAME,
            config,
        )))
        .await
        .unwrap()
    }

    pub async fn stop(&mut self) {
        self.child.start_kill().unwrap();
        complete(self.child.wait()).await.unwrap();
        println!("[server] Test server process terminated.");
    }
}

pub async fn run_arguments(arguments: impl IntoIterator<Item = &'static str>) -> Output {
    complete(binary().args(arguments).spawn().unwrap().wait_with_output())
        .await
        .unwrap()
}

/// The server binary, started without any setting of the environment that
/// runs the tests.
fn binary() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pubsub"));
    command
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with(VARIABLE_PREFIX) {
            command.env_remove(name);
        }
    }
    command
}

pub async fn complete<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .expect("server process operation completed")
}
