//! The settings template, `.env.example`, as the command line defines it.

use crate::cli::server_command;
use clap::{Arg, ArgAction};
use std::path::PathBuf;

/// Set when running the tests to rewrite the template instead of failing.
const UPDATE_VARIABLE: &str = "UPDATE_ENV_EXAMPLE";
pub const HOW_TO_UPDATE: &str = ".env.example is out of date: run `UPDATE_ENV_EXAMPLE=1 cargo test -p pubsub settings_template` to rewrite it";
const LINE_WIDTH: usize = 78;
const HEADER: &str = "\
# Settings of the pubsub relay, as environment variables.
#
# Copy this file to `.env` in the directory the server starts from, or give
# it to Docker with `--env-file`, then uncomment the lines to change.
#
# Each variable is the option of the same name: PUBSUB_MAX_TOPICS is
# --max-topics. An option on the command line wins over a variable, and a
# variable already set in the environment wins over this file.
#
# A line left commented out keeps the default. An empty value is a value: it
# does not mean \"use the default\".
#
# This file is generated from the command line and checked by the tests. To
# rewrite it after changing an option:
#     UPDATE_ENV_EXAMPLE=1 cargo test -p pubsub settings_template
";

/// What `.env.example` must hold: every option as a commented-out variable,
/// with what it does and its default.
pub fn expected_template() -> String {
    let command = server_command();
    let settings: Vec<String> = command.get_arguments().filter_map(setting).collect();
    format!("{HEADER}\n{}", settings.join("\n"))
}

/// What `.env.example` holds, whatever line endings the checkout gave it.
pub fn documented_template() -> String {
    std::fs::read_to_string(template_path())
        .expect(".env.example sits next to the root Cargo.toml")
        .replace("\r\n", "\n")
}

/// Rewrites `.env.example` when the tests were asked to.
pub fn rewrite_template_when_asked(expected: &str) {
    if std::env::var_os(UPDATE_VARIABLE).is_some() {
        std::fs::write(template_path(), expected).unwrap();
    }
}

fn template_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".env.example")
}

fn setting(option: &Arg) -> Option<String> {
    let variable = option.get_env()?.to_str()?;
    let purpose = option.get_help().map(ToString::to_string)?;
    let default = default_of(option);
    let status = if option.is_required_set() {
        "Required.".to_owned()
    } else if default.is_empty() {
        "Not set by default.".to_owned()
    } else {
        format!("Default: {default}")
    };
    Some(format!(
        "{}# {status}\n#{variable}={default}\n",
        commented(&purpose)
    ))
}

/// What `option` is when nothing sets it, as it would be written in a
/// variable. A switch is off.
fn default_of(option: &Arg) -> String {
    if matches!(option.get_action(), ArgAction::SetTrue) {
        return false.to_string();
    }
    option
        .get_default_values()
        .iter()
        .map(|value| value.to_string_lossy())
        .collect::<Vec<_>>()
        .join(",")
}

/// `text` as comment lines no wider than the template.
fn commented(text: &str) -> String {
    let mut lines = String::new();
    let mut line = String::from("#");
    for word in text.split_whitespace() {
        if line.len() + 1 + word.len() > LINE_WIDTH {
            lines.push_str(&line);
            lines.push('\n');
            line = String::from("#");
        }
        line.push(' ');
        line.push_str(word);
    }
    lines.push_str(&line);
    lines.push('\n');
    lines
}
