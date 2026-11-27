//! Checks of the load test's own accounting: a run must not look healthy
//! when it failed to send what its scenario asked for.

mod fixtures;

#[allow(dead_code)]
#[path = "../player_load.rs"]
mod workload;

use workload::{arguments, receives, schedule, sends};

#[path = "checks/receiving.rs"]
mod receiving_checks;
#[path = "checks/scheduling.rs"]
mod scheduling_checks;

use fixtures::*;
use sends::{Sends, problems};

#[test]
fn aggregating_publishers_preserves_the_worst_scheduling_delay() {
    use std::time::Duration;

    let mut first = everything_sent();
    first.record_scheduling_delay(Duration::from_millis(3));
    let mut second = everything_sent();
    second.record_scheduling_delay(Duration::from_millis(10));
    second.record_scheduling_delay(Duration::from_millis(1));

    first.merge(second);

    assert_eq!(first.max_scheduling_delay(), Duration::from_millis(10));
}

#[test]
fn a_send_that_fails_still_counts_as_attempted() {
    let sends = some_sends().accepted(3).failed(2).build();

    assert_eq!((sends.attempted(), sends.failed()), (5, 2));
}

#[test]
fn publishers_of_the_same_traffic_add_up() {
    let mut all = some_sends().accepted(3).build();

    all.merge(some_sends().accepted(1).failed(2).build());

    assert_eq!((all.attempted(), all.failed()), (6, 2));
}

#[test]
fn a_run_that_sent_everything_has_no_problem() {
    let found = problems(&everything_sent(), &everything_sent());

    assert_eq!(found, Vec::<String>::new());
}

#[test]
fn failed_sends_are_reported_with_the_first_reason() {
    let state = some_sends()
        .accepted(1)
        .failed_because(A_REASON)
        .failed_because(ANOTHER_REASON)
        .build();

    let found = problems(&everything_sent(), &state);

    assert_eq!(
        found,
        [format!(
            "2 of 3 state sends failed, the first with: {A_REASON}"
        )]
    );
}

#[test]
fn the_first_reason_survives_adding_publishers_up() {
    let mut inputs = everything_sent();
    inputs.merge(some_sends().failed_because(A_REASON).build());
    inputs.merge(some_sends().failed_because(ANOTHER_REASON).build());

    let found = problems(&inputs, &everything_sent());

    assert_eq!(found.len(), 1);
    assert!(found[0].ends_with(A_REASON), "{found:?}");
}

#[test]
fn traffic_that_was_never_sent_is_a_problem_not_a_perfect_score() {
    let found = problems(&everything_sent(), &Sends::default());

    assert_eq!(found, ["no state was sent"]);
}

#[test]
fn each_kind_of_traffic_is_reported() {
    let failing = some_sends().failed(1).build();

    let found = problems(&failing, &failing);

    assert_eq!(found.len(), 2);
}
