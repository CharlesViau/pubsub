//! Settings read from the environment.
//!
//! Every flag can also be given as a variable named after it, and a `.env`
//! file in the working directory fills in the variables that are not set.
//! A flag wins over a variable, a variable over the file, and the file over
//! the default.

use clap::Arg;

/// What the name of every variable starts with.
const PREFIX: &str = "PUBSUB_";

/// The file that fills in the variables the environment does not set.
pub(super) const FILE: &str = ".env";

/// Lets `argument` also be given as the variable named after its flag.
pub(super) fn also_read_from(argument: Arg) -> Arg {
    let variable = variable_for(argument.get_id().as_str());
    argument.env(variable)
}

/// The variable that carries the setting of `flag`: `max-topics` is read
/// from `PUBSUB_MAX_TOPICS`.
pub(super) fn variable_for(flag: &str) -> String {
    format!("{PREFIX}{}", flag.replace('-', "_").to_uppercase())
}

/// Reads the `.env` file of the working directory, when there is one, into
/// the variables that are not set yet, and says whether a file was read.
///
/// This changes the environment of the process, which is only sound while
/// the process has a single thread: call it before anything else starts.
pub(super) fn load_file() -> Result<bool, dotenvy::Error> {
    match dotenvy::from_path(FILE) {
        Ok(()) => Ok(true),
        Err(error) if error.not_found() => Ok(false),
        Err(error) => Err(error),
    }
}
