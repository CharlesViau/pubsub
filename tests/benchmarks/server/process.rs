use super::control::{
    self, MAXIMUM_CONTROL_LINE_BYTES, ROLE_ARGUMENT, TrafficSample, invalid_snapshot,
};
use super::{Error, settings::Settings, tls::Identity};
use std::io;
use std::net::SocketAddr;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdout, Command};
use tokio::time::timeout;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(15);
const EXIT_TIMEOUT: Duration = Duration::from_secs(15);
const FORCED_EXIT_TIMEOUT: Duration = Duration::from_secs(5);
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(5);
#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x08000000;

pub(crate) struct ServerProcess {
    child: Child,
    output: BufReader<ChildStdout>,
    snapshots_taken: usize,
}

impl ServerProcess {
    pub async fn start(
        settings: &Settings,
        identity: &Identity,
    ) -> Result<(Self, SocketAddr), Error> {
        let files = identity.write_files()?;
        let mut command = command(settings)?;
        command.arg("--certificate").arg(&files.certificate);
        command.arg("--private-key").arg(&files.private_key);
        let mut child = command.spawn()?;
        eprintln!(
            "server_pid={}",
            child.id().expect("the server process has started")
        );
        let mut output = BufReader::new(child.stdout.take().expect("the server output is piped"));
        let readiness = timeout(STARTUP_TIMEOUT, read_address(&mut output))
            .await
            .map_err(Error::from)
            .and_then(|result| result);
        let address = match readiness {
            Ok(address) => address,
            Err(error) => return Err(terminate_after_failure(&mut child, error).await),
        };
        Ok((
            Self {
                child,
                output,
                snapshots_taken: 0,
            },
            address,
        ))
    }

    pub async fn snapshot_traffic(&mut self) -> Result<TrafficSample, Error> {
        if self.snapshots_taken == control::MAXIMUM_SNAPSHOTS {
            return Err(control::snapshot_limit_reached().into());
        }
        let result = timeout(SNAPSHOT_TIMEOUT, self.request_snapshot())
            .await
            .map_err(Error::from)
            .and_then(|result| result);
        match result {
            Ok(sample) => {
                self.snapshots_taken += 1;
                Ok(sample)
            }
            Err(error) => Err(terminate_after_failure(&mut self.child, error).await),
        }
    }

    async fn request_snapshot(&mut self) -> Result<TrafficSample, Error> {
        let input = self
            .child
            .stdin
            .as_mut()
            .ok_or_else(|| invalid_snapshot("the server control input is closed"))?;
        input
            .write_all(control::SNAPSHOT_COMMAND.as_bytes())
            .await?;
        input.flush().await?;
        control::parse_snapshot(&read_control_line(&mut self.output).await?)
    }

    pub async fn shutdown(mut self) -> Result<(), Error> {
        drop(self.child.stdin.take());
        let completion = timeout(EXIT_TIMEOUT, self.child.wait())
            .await
            .map_err(Error::from)
            .and_then(|result| result.map_err(Error::from));
        let status = match completion {
            Ok(status) => status,
            Err(error) => return Err(terminate_after_failure(&mut self.child, error).await),
        };
        if !status.success() {
            return Err(
                io::Error::other(format!("The server process exited with {status}")).into(),
            );
        }
        Ok(())
    }
}

async fn terminate_after_failure(child: &mut Child, failure: Error) -> Error {
    match timeout(FORCED_EXIT_TIMEOUT, child.kill()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => eprintln!("Server process cleanup failed: {error}"),
        Err(_) => eprintln!("Server process cleanup exceeded its forced-exit deadline"),
    }
    failure
}

fn command(settings: &Settings) -> Result<Command, Error> {
    let mut command = Command::new(std::env::current_exe()?);
    command.arg(ROLE_ARGUMENT).args([
        "--workers".into(),
        settings.workers.to_string(),
        "--topics".into(),
        settings.topics.to_string(),
        "--max-connections".into(),
        settings.max_connections.to_string(),
        "--command-capacity".into(),
        settings.command_capacity.to_string(),
        "--mailbox-capacity".into(),
        settings.mailbox_capacity.to_string(),
        "--delivery-batch-size".into(),
        settings.delivery_batch_size.to_string(),
    ]);
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    #[cfg(windows)]
    command.creation_flags(CREATE_NO_WINDOW);
    Ok(command)
}

async fn read_address(output: &mut BufReader<ChildStdout>) -> Result<SocketAddr, Error> {
    let line = read_control_line(output).await?;
    let address = line
        .strip_prefix("READY ")
        .ok_or_else(|| invalid_snapshot("the server did not report readiness"))?;
    Ok(address.trim().parse()?)
}

async fn read_control_line(output: &mut BufReader<ChildStdout>) -> Result<String, Error> {
    let mut line = String::new();
    output
        .take(MAXIMUM_CONTROL_LINE_BYTES)
        .read_line(&mut line)
        .await?;
    if !line.ends_with('\n') {
        return Err(invalid_snapshot("the server control reply is missing or too long").into());
    }
    Ok(line)
}
