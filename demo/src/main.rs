//! A narrated run of the relay, for presentations.
//!
//! One terminal shows two relays, a zone server and three players, and says
//! in plain words what each of them does. Nothing else depends on this
//! crate: deleting its folder and its line in the workspace removes it.

mod cast;
mod position;
mod stage;
mod story;

use stage::{Pace, Stage};
use std::io::IsTerminal;
use std::process::ExitCode;

const USAGE: &str = "\
Shows the relay at work: two relays, a zone server and three players.

Usage: demo [--auto | --fast]

  (no option)  wait for Enter before each act, to leave time to talk
  --auto       move on by itself, slowly enough to read
  --fast       do not wait at all";

#[tokio::main]
async fn main() -> ExitCode {
    let pace = match pace_asked_for(std::env::args().skip(1)) {
        Ok(pace) => pace,
        Err(message) => {
            eprintln!("{message}\n\n{USAGE}");
            return ExitCode::FAILURE;
        }
    };
    let Some(pace) = pace else {
        println!("{USAGE}");
        return ExitCode::SUCCESS;
    };
    match story::tell(&mut Stage::new(pace)).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(problem) => {
            eprintln!("the demo stopped: {problem}");
            ExitCode::FAILURE
        }
    }
}

/// The pace the arguments ask for, or `None` when they ask for the usage.
fn pace_asked_for(arguments: impl Iterator<Item = String>) -> Result<Option<Pace>, String> {
    let mut pace = default_pace();
    for argument in arguments {
        pace = match argument.as_str() {
            "--auto" => Pace::Automatic,
            "--fast" => Pace::Fast,
            "--help" | "-h" => return Ok(None),
            unknown => return Err(format!("unknown option: {unknown}")),
        };
    }
    Ok(Some(pace))
}

/// A presenter at a keyboard sets the pace; without one the demo runs alone.
fn default_pace() -> Pace {
    if std::io::stdin().is_terminal() {
        Pace::Presenter
    } else {
        Pace::Automatic
    }
}
