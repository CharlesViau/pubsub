use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};

pub(super) const MODE_ENV: &str = "PUBSUB_COMMAND_PROCESS_TEST_MODE";
pub(super) const READY_ADDRESS_ENV: &str = "PUBSUB_COMMAND_PROCESS_READY_ADDRESS";
pub(super) const LARGE_OUTPUT_MODE: &str = "large-output";
pub(super) const FAILURE_MODE: &str = "failure";
pub(super) const BLOCKING_MODE: &str = "blocking";
pub(super) const STDOUT_BEGIN: &[u8] = b"<fixture-stdout-begin>";
pub(super) const STDOUT_END: &[u8] = b"<fixture-stdout-end>";
pub const FAILURE_EXIT_CODE: i32 = 37;
pub const FAILURE_MESSAGE: &[u8] = b"a controlled command failure\n";
const PIPE_PAYLOAD_BYTES: usize = 1024 * 1024;

pub fn stdout_payload() -> Vec<u8> {
    vec![b'o'; PIPE_PAYLOAD_BYTES]
}

pub fn stderr_payload() -> Vec<u8> {
    vec![b'e'; PIPE_PAYLOAD_BYTES]
}

pub fn run_child_mode() {
    let Ok(mode) = std::env::var(MODE_ENV) else {
        return;
    };
    let status = match mode.as_str() {
        LARGE_OUTPUT_MODE => write_large_output(),
        FAILURE_MODE => write_failure(),
        BLOCKING_MODE => hold_listening_port(),
        _ => panic!("unknown command fixture mode"),
    };
    std::process::exit(status);
}

fn write_large_output() -> i32 {
    let mut stdout = std::io::stdout().lock();
    stdout.write_all(STDOUT_BEGIN).unwrap();
    stdout.write_all(&stdout_payload()).unwrap();
    stdout.write_all(STDOUT_END).unwrap();
    stdout.flush().unwrap();
    let mut stderr = std::io::stderr().lock();
    stderr.write_all(&stderr_payload()).unwrap();
    stderr.flush().unwrap();
    0
}

fn write_failure() -> i32 {
    let mut stderr = std::io::stderr().lock();
    stderr.write_all(FAILURE_MESSAGE).unwrap();
    stderr.flush().unwrap();
    FAILURE_EXIT_CODE
}

fn hold_listening_port() -> i32 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let ready_address = std::env::var(READY_ADDRESS_ENV).unwrap();
    let mut ready = TcpStream::connect(ready_address).unwrap();
    ready
        .write_all(listener.local_addr().unwrap().to_string().as_bytes())
        .unwrap();
    ready.shutdown(std::net::Shutdown::Write).unwrap();
    let mut acknowledgement = [0_u8; 1];
    ready.read_exact(&mut acknowledgement).unwrap();
    let _ = listener.accept();
    0
}
