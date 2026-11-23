#[path = "runtime.rs"]
mod server;
#[path = "role.rs"]
mod server_role;
#[path = "checks/smoke.rs"]
mod smoke;

use clap::{Arg, ArgAction, Command, value_parser};
use server::Error;
use std::num::NonZeroUsize;
use std::process::ExitCode;
use std::time::Duration;

const TEST_NAME: &str = "isolated_server_serves_two_snapshots_and_releases_its_socket";
const TEST_TIMEOUT: Duration = Duration::from_secs(30);

fn main() -> ExitCode {
    if let Some(result) = server_role::run_if_requested() {
        return exit_status(result);
    }
    let selected = select_test().unwrap_or_else(|error| error.exit());
    if !selected {
        return ExitCode::SUCCESS;
    }
    let result = run_test();
    println!(
        "test {TEST_NAME} ... {}",
        if result.is_ok() { "ok" } else { "FAILED" }
    );
    exit_status(result)
}

fn run_test() -> Result<(), Error> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async { tokio::time::timeout(TEST_TIMEOUT, smoke::run()).await })??;
    Ok(())
}

fn exit_status(result: Result<(), Error>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn select_test() -> Result<bool, clap::Error> {
    let matches = test_command().try_get_matches()?;
    let matches_name = |filter: &String| {
        if matches.get_flag("exact") {
            TEST_NAME == filter
        } else {
            TEST_NAME.contains(filter.as_str())
        }
    };
    let included = matches
        .get_many::<String>("filters")
        .is_none_or(|mut filters| filters.any(matches_name));
    let skipped = matches
        .get_many::<String>("skip")
        .is_some_and(|mut filters| filters.any(matches_name));
    let selected = included && !skipped && !matches.get_flag("ignored");
    if matches.get_flag("list") {
        if selected {
            println!("{TEST_NAME}: test");
        }
        return Ok(false);
    }
    Ok(selected)
}

fn test_command() -> Command {
    Command::new("isolated_server_checks")
        .arg(Arg::new("filters").num_args(0..))
        .arg(Arg::new("skip").long("skip").action(ArgAction::Append))
        .args(
            [
                "exact",
                "list",
                "ignored",
                "include-ignored",
                "nocapture",
                "show-output",
            ]
            .map(|name| Arg::new(name).long(name).action(ArgAction::SetTrue)),
        )
        .arg(
            Arg::new("quiet")
                .long("quiet")
                .short('q')
                .action(ArgAction::SetTrue),
        )
        .arg(
            Arg::new("color")
                .long("color")
                .value_parser(["auto", "always", "never"]),
        )
        .arg(
            Arg::new("format")
                .long("format")
                .value_parser(["pretty", "terse"]),
        )
        .arg(
            Arg::new("test-threads")
                .long("test-threads")
                .value_parser(value_parser!(NonZeroUsize)),
        )
}
