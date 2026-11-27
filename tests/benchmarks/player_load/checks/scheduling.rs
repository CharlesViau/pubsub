use crate::fixtures::*;
use crate::sends::problems;

#[tokio::test(start_paused = true)]
async fn a_final_tick_waking_just_after_the_window_is_still_attempted() {
    let (sends, delay) = a_final_tick_resumed_after_the_window().await;

    assert_eq!(
        (sends.planned(), sends.attempted(), sends.missed(), delay),
        (20, 20, 0, Some(std::time::Duration::from_millis(1)))
    );
}

#[test]
fn publication_rates_fit_the_counter_and_a_nonzero_timer_period() {
    for invalid in ["0", "1000000001", "4294967296", "4294967297"] {
        assert!(a_parsed_rate(invalid).is_err(), "{invalid}");
    }
}

#[test]
fn publication_rate_boundaries_are_accepted_without_truncation() {
    assert_eq!(
        ["1", "1000000000"].map(|rate| a_parsed_rate(rate).unwrap()),
        [1, 1_000_000_000]
    );
}

#[tokio::test(start_paused = true)]
async fn ticks_missed_after_successful_sends_still_fail_the_scenario() {
    let sends = a_publisher_resumed_after_its_deadline().await;

    let found = problems(&sends, &everything_sent());

    assert_eq!(
        (
            sends.planned(),
            sends.attempted(),
            sends.failed(),
            sends.missed(),
            found
        ),
        (
            4,
            2,
            0,
            2,
            vec!["2 of 4 planned input sends were missed".to_owned()]
        )
    );
}

#[tokio::test(start_paused = true)]
async fn a_fractional_tick_period_does_not_add_an_extra_planned_send() {
    let sends = tokio::spawn(a_thirty_hertz_publisher()).await.unwrap();

    assert_eq!(
        (
            sends.planned(),
            sends.attempted(),
            sends.failed(),
            sends.missed()
        ),
        (30, 30, 0, 0)
    );
}

#[tokio::test(start_paused = true)]
async fn a_staggered_publisher_keeps_the_same_planned_rate() {
    let sends = a_staggered_publisher().await;

    assert_eq!(
        (sends.planned(), sends.attempted(), sends.missed()),
        (4, 4, 0)
    );
}

#[tokio::test(start_paused = true)]
async fn aggregate_missed_sends_cannot_be_hidden_by_another_publisher() {
    let mut sends = a_publisher_resumed_after_its_deadline().await;

    sends.merge(everything_sent());

    assert_eq!(
        (sends.planned(), sends.attempted(), sends.missed()),
        (8, 6, 2)
    );
}
