mod config;
mod measurement;
mod payload;
mod progress;
mod report;
mod schedule;
mod server;
#[path = "server/role.rs"]
mod server_role;
mod topic_assignment;
mod traffic;
mod traffic_profile;
mod verification;
mod workload;

use config::Config;
use std::process::ExitCode;

fn main() -> ExitCode {
    if let Some(result) = server_role::run_if_requested() {
        return exit_status(result.map(|()| true));
    }
    let config = Config::try_parse_from(std::env::args_os()).unwrap_or_else(|error| error.exit());
    exit_status(execute(&config))
}

fn exit_status(result: Result<bool, workload::Error>) -> ExitCode {
    match result {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("Benchmark failed: {error}");
            ExitCode::FAILURE
        }
    }
}

fn execute(config: &Config) -> Result<bool, workload::Error> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(config.workers.get())
        .enable_all()
        .build()?;
    let (planned, result) = runtime.block_on(workload::run(config))?;
    let report = report::Report::new(config, planned, result);
    if config.terminal {
        println!("{}", report.render_terminal(config));
    } else {
        report.write_csv(config);
    }
    Ok(report.succeeded())
}
