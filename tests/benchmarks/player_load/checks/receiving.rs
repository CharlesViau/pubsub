use crate::fixtures::*;

#[tokio::test(start_paused = true)]
async fn a_receive_error_during_drain_is_reported_after_all_sends_succeeded() {
    let (sends, failures) = tokio::spawn(a_receive_failure_after_sending())
        .await
        .unwrap();

    assert_eq!(
        (
            sends.missed(),
            sends.failed(),
            failures.count(),
            failures.problem()
        ),
        (
            0,
            0,
            1,
            Some(format!(
                "1 receiver failed before the drain deadline, the first with: state: {ANOTHER_REASON}"
            ))
        )
    );
}

#[tokio::test(start_paused = true)]
async fn reaching_the_drain_deadline_without_a_receive_error_is_normal() {
    let failures = a_completed_drain().await;

    assert_eq!((failures.count(), failures.problem()), (0, None));
}

#[tokio::test(start_paused = true)]
async fn an_already_elapsed_deadline_takes_precedence_over_a_receive_error() {
    let result = a_receive_error_after_the_drain_deadline().await;

    assert_eq!(result, Ok(None));
}

#[tokio::test(start_paused = true)]
async fn a_receive_error_ready_at_the_deadline_is_normal_drain_completion() {
    let result = a_receive_error_at_the_drain_deadline().await;

    assert_eq!(result, Ok(None));
}
