use std::io::{self, Read};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

const PROCESS_POLL_INTERVAL: Duration = Duration::from_millis(10);
const OUTPUT_CHUNK_BYTES: usize = 8192;
#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x08000000;

pub fn capture(command: Command, timeout: Duration) -> io::Result<Output> {
    let deadline = Instant::now().checked_add(timeout).ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "command timeout is too large")
    })?;
    CommandProcess::spawn(command)?.wait(deadline)
}

pub(crate) struct CommandProcess {
    child: Option<Child>,
}

impl CommandProcess {
    pub(crate) fn spawn(mut command: Command) -> io::Result<Self> {
        command.stdout(Stdio::piped()).stderr(Stdio::piped());
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            command.creation_flags(CREATE_NO_WINDOW);
        }
        Ok(Self {
            child: Some(command.spawn()?),
        })
    }

    pub(crate) fn wait(mut self, deadline: Instant) -> io::Result<Output> {
        let child = self.child.as_mut().expect("the command is owned");
        let stdout = OutputReader::start(child.stdout.take().expect("stdout is piped"))?;
        let stderr = OutputReader::start(child.stderr.take().expect("stderr is piped"))?;
        let status = self.wait_for_exit(deadline)?;
        let output = Output {
            status,
            stdout: stdout.finish(deadline)?,
            stderr: stderr.finish(deadline)?,
        };
        drop(self.child.take());
        Ok(output)
    }

    fn wait_for_exit(&mut self, deadline: Instant) -> io::Result<ExitStatus> {
        let child = self.child.as_mut().expect("the command is owned");
        loop {
            if let Some(status) = child.try_wait()? {
                return Ok(status);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(command_timed_out());
            }
            thread::sleep(remaining.min(PROCESS_POLL_INTERVAL));
        }
    }
}

struct OutputReader {
    result: Receiver<io::Result<Vec<u8>>>,
    cancelled: Arc<AtomicBool>,
}

impl OutputReader {
    fn start(pipe: impl Read + Send + 'static) -> io::Result<Self> {
        let (sender, result) = mpsc::channel();
        let cancelled = Arc::new(AtomicBool::new(false));
        let cancellation = Arc::clone(&cancelled);
        thread::Builder::new().spawn(move || {
            let _ = sender.send(read_output(pipe, &cancellation));
        })?;
        Ok(Self { result, cancelled })
    }

    fn finish(self, deadline: Instant) -> io::Result<Vec<u8>> {
        self.result
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|error| match error {
                RecvTimeoutError::Timeout => command_timed_out(),
                RecvTimeoutError::Disconnected => {
                    io::Error::other("the command output reader stopped unexpectedly")
                }
            })?
    }
}

impl Drop for OutputReader {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Relaxed);
    }
}

fn read_output(mut pipe: impl Read, cancelled: &AtomicBool) -> io::Result<Vec<u8>> {
    let mut output = Vec::new();
    let mut buffer = [0_u8; OUTPUT_CHUNK_BYTES];
    while !cancelled.load(Ordering::Relaxed) {
        match pipe.read(&mut buffer) {
            Ok(0) => break,
            Ok(length) => output.extend_from_slice(&buffer[..length]),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(output)
}

fn command_timed_out() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "command timed out")
}

impl Drop for CommandProcess {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
