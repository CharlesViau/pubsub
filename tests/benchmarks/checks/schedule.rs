use crate::{config::Config, schedule::Schedule};
use std::time::{Duration, Instant};

fn a_schedule(arguments: &[&str]) -> Schedule {
    let config = Config::try_parse_from(
        [
            "quic_load",
            "--rate",
            "10",
            "--duration-secs",
            "2",
            "--warmup-secs",
            "1",
        ]
        .into_iter()
        .chain(arguments.iter().copied()),
    )
    .unwrap();
    Schedule::new(&config, Instant::now())
}

#[test]
fn publications_follow_absolute_deadlines() {
    let schedule = a_schedule(&[]);
    let offsets = [0, 1, 2].map(|sequence| schedule.offset(sequence));
    assert_eq!(
        offsets,
        [
            Duration::ZERO,
            Duration::from_millis(100),
            Duration::from_millis(200)
        ]
    );
}

#[test]
fn a_burst_shares_one_deadline() {
    let schedule = a_schedule(&["--burst", "4"]);
    let offsets = [3, 4, 5].map(|sequence| schedule.offset(sequence));
    assert_eq!(
        offsets,
        [
            Duration::ZERO,
            Duration::from_millis(400),
            Duration::from_millis(400)
        ]
    );
}

#[test]
fn measured_publications_exclude_a_burst_started_during_warmup() {
    let schedule = a_schedule(&["--burst", "4"]);
    assert_eq!(schedule.measured_publications(), 18);
}

#[test]
fn the_publication_budget_is_not_rounded_up_to_a_complete_burst() {
    let schedule = a_schedule(&["--burst", "4"]);
    assert_eq!(schedule.total_publications(), 30);
}

#[test]
fn measurement_has_an_inclusive_start_and_exclusive_end() {
    let schedule = a_schedule(&[]);
    let measured = [
        Duration::ZERO,
        Duration::from_secs(1),
        Duration::from_secs(3),
    ]
    .map(|offset| schedule.measured(offset));
    assert_eq!(measured, [false, true, false]);
}

#[test]
fn the_drain_deadline_follows_the_active_window() {
    let schedule = a_schedule(&[]);
    assert_eq!(schedule.drain_end() - schedule.active_end(), schedule.drain);
}
