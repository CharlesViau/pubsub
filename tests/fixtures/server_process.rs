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
const SERVER_NAME: &str = "localhost";
const A_TOPIC: u32 = 41;
const WORKER_THREADS: &str = "2";
const OPERATION_TIMEOUT: Duration = Duration::from_secs(15);
const LISTENING_PREFIX: &str = "QUIC server listening on ";

pub fn a_topic() -> TopicId {
    TopicId(A_TOPIC)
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
    std::fs::write(directory.path().join("server.pem"), &certificate).unwrap();
    std::fs::write(directory.path().join("server-key.pem"), &private_key).unwrap();
    ServerProcessBuilder {
        directory,
        address: LOOPBACK_ADDRESS.parse().unwrap(),
        certificate: "server.pem".into(),
        trusted_certificate: certificate,
        private_key,
    }
}

pub struct ServerProcessBuilder {
    directory: TempDir,
    address: SocketAddr,
    certificate: PathBuf,
    trusted_certificate: String,
    private_key: String,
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

    fn spawn(&self) -> Child {
        binary()
            .current_dir(self.directory.path())
            .arg("--cert")
            .arg(&self.certificate)
            .args([
                "--key",
                "server-key.pem",
                "--service-ca",
                "server.pem",
                "--bind",
                &self.address.to_string(),
                "--topic",
                &A_TOPIC.to_string(),
                "--workers",
                WORKER_THREADS,
            ])
            .spawn()
            .unwrap()
    }

    pub async fn output(&self) -> Output {
        complete(self.spawn().wait_with_output()).await.unwrap()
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

fn binary() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pubsub"));
    command
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

pub async fn complete<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .expect("server process operation completed")
}
