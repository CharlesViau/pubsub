use crate::server::control::{ROLE_ARGUMENT, invalid_snapshot};
use crate::server::{Error, TrafficObservation, control};
use crate::server::{SHUTDOWN_TIMEOUT, loopback_address, settings::Settings};
use ::relay::QuicServer;
use clap::{Arg, ArgMatches, Command, value_parser};
use communication::quic::tls::server_config_with_optional_client_auth_from_pem;
use std::ffi::OsStr;
use std::io::{self, BufRead, Write};
use std::num::{NonZeroU32, NonZeroUsize};
use std::path::PathBuf;
use tokio::time::timeout;

pub fn run_if_requested() -> Option<Result<(), Error>> {
    let mut arguments = std::env::args_os();
    let executable = arguments.next()?;
    if arguments.next().as_deref() != Some(OsStr::new(ROLE_ARGUMENT)) {
        return None;
    }
    Some(run(std::iter::once(executable).chain(arguments)))
}

fn run(arguments: impl Iterator<Item = std::ffi::OsString>) -> Result<(), Error> {
    let matches = command().try_get_matches_from(arguments)?;
    let settings = settings(&matches);
    let certificate = std::fs::read(value::<PathBuf>(&matches, "certificate"))?;
    let private_key = std::fs::read(value::<PathBuf>(&matches, "private-key"))?;
    let tls =
        server_config_with_optional_client_auth_from_pem(&certificate, &private_key, &certificate)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(settings.workers.get())
        .enable_all()
        .build()?;
    runtime.block_on(serve(settings, tls))
}

async fn serve(settings: Settings, tls: communication::quic::ServerConfig) -> Result<(), Error> {
    let server = QuicServer::bind(loopback_address(), tls, settings.broker_config())?;
    println!("READY {}", server.local_addr()?);
    io::stdout().flush()?;
    let server = tokio::task::spawn_blocking(move || observe_until_shutdown(server)).await??;
    timeout(SHUTDOWN_TIMEOUT, server.shutdown()).await??;
    Ok(())
}

fn observe_until_shutdown(server: QuicServer) -> Result<QuicServer, Error> {
    let runtime = tokio::runtime::Handle::current();
    let mut input = io::stdin().lock();
    let mut observation = TrafficObservation::default();
    while read_snapshot_command(&mut input)? {
        let sample = runtime.block_on(observation.snapshot(&server))?;
        println!("{}", control::snapshot_line(sample)?);
        io::stdout().flush()?;
    }
    Ok(server)
}

fn read_snapshot_command(input: &mut impl BufRead) -> io::Result<bool> {
    let mut line = String::new();
    let bytes =
        std::io::Read::take(input, control::MAXIMUM_CONTROL_LINE_BYTES).read_line(&mut line)?;
    if bytes == 0 {
        return Ok(false);
    }
    if line != control::SNAPSHOT_COMMAND {
        return Err(invalid_snapshot(
            "the server received an invalid snapshot command",
        ));
    }
    Ok(true)
}

fn settings(matches: &ArgMatches) -> Settings {
    Settings {
        workers: value(matches, "workers"),
        topics: value(matches, "topics"),
        max_connections: value(matches, "max-connections"),
        command_capacity: value(matches, "command-capacity"),
        mailbox_capacity: value(matches, "mailbox-capacity"),
        delivery_batch_size: value(matches, "delivery-batch-size"),
    }
}

fn command() -> Command {
    Command::new("quic-load-server")
        .args([
            count("workers"),
            count("max-connections"),
            count("command-capacity"),
            count("mailbox-capacity"),
            count("delivery-batch-size"),
        ])
        .arg(
            Arg::new("topics")
                .long("topics")
                .required(true)
                .value_parser(value_parser!(NonZeroU32)),
        )
        .args([path("certificate"), path("private-key")])
}

fn count(name: &'static str) -> Arg {
    Arg::new(name)
        .long(name)
        .required(true)
        .value_parser(value_parser!(NonZeroUsize))
}

fn path(name: &'static str) -> Arg {
    Arg::new(name)
        .long(name)
        .required(true)
        .value_parser(value_parser!(PathBuf))
}

fn value<T: Clone + Send + Sync + 'static>(matches: &ArgMatches, name: &str) -> T {
    matches
        .get_one::<T>(name)
        .expect("required child arguments are validated")
        .clone()
}
