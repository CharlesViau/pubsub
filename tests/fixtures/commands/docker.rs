#[path = "container.rs"]
mod container;
#[path = "process.rs"]
mod process;

use std::ffi::OsStr;
use std::io;
use std::process::Command;
use std::time::Duration;

const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
type Error = Box<dyn std::error::Error + Send + Sync>;
pub type Container = container::Container<fn(&[&str]) -> Result<String, Error>>;

pub fn create_container(arguments: &[&str]) -> Result<Container, Error> {
    Container::create(unique_container_name()?, arguments, container_command)
}

fn unique_container_name() -> Result<String, Error> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes)
        .map_err(|_| io::Error::other("could not generate a test container name"))?;
    let suffix: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    Ok(format!("pubsub-test-{suffix}"))
}

fn container_command(arguments: &[&str]) -> Result<String, Error> {
    docker(arguments.iter().copied())
}

pub fn docker(arguments: impl IntoIterator<Item = impl AsRef<OsStr>>) -> Result<String, Error> {
    let mut command = Command::new("docker");
    command.args(arguments);
    let output = process::capture(command, COMMAND_TIMEOUT)?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "Docker failed with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ))
        .into());
    }
    Ok(String::from_utf8(output.stdout)?.trim().to_owned())
}
