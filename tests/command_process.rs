#[path = "fixtures/command_process/mod.rs"]
mod fixtures;
#[path = "fixtures/commands/process.rs"]
mod process;

use fixtures::*;
use std::io;

#[test]
#[ignore = "subprocess fixture invoked explicitly by the command-process tests"]
fn command_process_fixture_child() {
    run_child_mode();
}

#[test]
fn large_stdout_and_stderr_are_captured_without_blocking_the_child() {
    let command = a_verbose_child();

    let output = process::capture(command, COMMAND_TIMEOUT).unwrap();

    assert!(
        output.status.success()
            && captured_stdout_payload(&output) == stdout_payload()
            && output.stderr == stderr_payload(),
        "the successful command must preserve both complete pipe payloads"
    );
}

#[test]
fn an_unsuccessful_command_preserves_its_exit_status_and_stderr() {
    let command = a_failing_child();

    let output = process::capture(command, COMMAND_TIMEOUT).unwrap();

    assert_eq!(
        (output.status.code(), output.stderr.as_slice()),
        (Some(FAILURE_EXIT_CODE), FAILURE_MESSAGE)
    );
}

#[test]
fn a_timed_out_command_releases_the_resource_held_by_its_child() {
    let (result, port_released) = capture_a_blocked_child();

    assert_eq!(
        (result.unwrap_err().kind(), port_released),
        (io::ErrorKind::TimedOut, true)
    );
}

#[test]
fn a_missing_program_reports_the_spawn_failure() {
    let (_directory, command) = a_missing_command();

    let result = process::capture(command, COMMAND_TIMEOUT);

    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::NotFound);
}
