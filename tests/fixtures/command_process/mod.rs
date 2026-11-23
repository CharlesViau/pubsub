mod child;

pub use child::{
    FAILURE_EXIT_CODE, FAILURE_MESSAGE, run_child_mode, stderr_payload, stdout_payload,
};

use crate::process;
use child::{
    BLOCKING_MODE, FAILURE_MODE, LARGE_OUTPUT_MODE, MODE_ENV, READY_ADDRESS_ENV, STDOUT_BEGIN,
    STDOUT_END,
};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::{Command, Output};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::TempDir;

pub const COMMAND_TIMEOUT: Duration = Duration::from_secs(5);
const BLOCKED_COMMAND_TIMEOUT: Duration = Duration::from_secs(2);
const READINESS_TIMEOUT: Duration = Duration::from_secs(5);
const READINESS_POLL_INTERVAL: Duration = Duration::from_millis(5);
const CHILD_TEST_NAME: &str = "command_process_fixture_child";

pub fn a_verbose_child() -> Command {
    a_child_command(LARGE_OUTPUT_MODE)
}

pub fn a_failing_child() -> Command {
    a_child_command(FAILURE_MODE)
}

pub fn a_missing_command() -> (TempDir, Command) {
    let directory = tempfile::tempdir().unwrap();
    let command = Command::new(directory.path().join("missing-command.exe"));
    (directory, command)
}

pub fn captured_stdout_payload(output: &Output) -> &[u8] {
    let marker = output
        .stdout
        .windows(STDOUT_BEGIN.len())
        .position(|bytes| bytes == STDOUT_BEGIN)
        .expect("the child wrote its stdout marker");
    output.stdout[marker + STDOUT_BEGIN.len()..]
        .strip_suffix(STDOUT_END)
        .expect("the child completed its stdout payload")
}

pub fn capture_a_blocked_child() -> (io::Result<Output>, bool) {
    let ready = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut command = a_child_command(BLOCKING_MODE);
    command.env(READY_ADDRESS_ENV, ready.local_addr().unwrap().to_string());
    let child = process::CommandProcess::spawn(command).unwrap();
    let held_address = receive_child_address(&ready);
    let result = child.wait(Instant::now() + BLOCKED_COMMAND_TIMEOUT);
    let port_released = TcpListener::bind(held_address).is_ok();
    if !port_released {
        drop(TcpStream::connect(held_address));
    }
    (result, port_released)
}

fn a_child_command(mode: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args([
        "--exact",
        CHILD_TEST_NAME,
        "--ignored",
        "--nocapture",
        "--test-threads=1",
    ]);
    command.env(MODE_ENV, mode);
    command
}

fn receive_child_address(listener: &TcpListener) -> SocketAddr {
    listener.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + READINESS_TIMEOUT;
    loop {
        match listener.accept() {
            Ok((mut stream, _)) => {
                stream.set_read_timeout(Some(READINESS_TIMEOUT)).unwrap();
                let mut address = String::new();
                stream.read_to_string(&mut address).unwrap();
                stream.write_all(&[1]).unwrap();
                return address.parse().unwrap();
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                assert!(
                    Instant::now() < deadline,
                    "the child did not report readiness"
                );
                thread::sleep(READINESS_POLL_INTERVAL);
            }
            Err(error) => panic!("receiving the child's listening address failed: {error}"),
        }
    }
}
