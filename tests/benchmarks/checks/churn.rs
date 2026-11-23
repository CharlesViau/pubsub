#[path = "fixtures/churn.rs"]
mod fixtures;

use crate::{report::Report, workload};
use fixtures::{
    ANOTHER_TOPIC, ANOTHER_TOPICS_PUBLISHER, UNKNOWN_PUBLISHER, a_churn_delivery,
    a_concurrent_churn_config, run_without_publications,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_harness_completes_churn_cycles_while_stable_deliveries_continue() {
    let config = a_concurrent_churn_config();

    let (planned, result) = workload::run(&config).await.unwrap();

    let churn_completed = result.churn.len() == config.churn_clients
        && result.churn.iter().all(|worker| {
            worker.completed > 0
                && worker.started == worker.completed + worker.stopped_at_end
                && worker.stopped_at_end <= 1
                && worker.received == worker.completed
                && worker.latency.count() == worker.completed
                && worker.failure.is_none()
        });
    let report = Report::new(&config, planned, result);
    assert_eq!((churn_completed, report.succeeded()), (true, true));
}

#[tokio::test]
async fn a_visit_without_a_delivery_stops_cleanly_at_the_declared_end() {
    let result = run_without_publications().await;

    assert_eq!(
        (
            result.started,
            result.completed,
            result.stopped_at_end,
            result.received,
            result.latency.count(),
            result.failure,
        ),
        (1, 0, 1, 0, 0, None),
    );
}

#[test]
fn a_visitor_can_join_after_the_first_sequence() {
    let delivery = a_churn_delivery();

    assert_eq!(delivery.validate(), Ok(()));
}

#[test]
fn a_visitor_rejects_corrupt_or_unrelated_publications() {
    let cases = [
        (
            a_churn_delivery().with_corrupted_body(),
            "the delivery payload body is corrupted",
        ),
        (
            a_churn_delivery().with_topic(ANOTHER_TOPIC),
            "delivery does not belong to the subscribed topic",
        ),
        (
            a_churn_delivery().with_publisher(UNKNOWN_PUBLISHER),
            "unknown publisher",
        ),
        (
            a_churn_delivery().with_publisher(ANOTHER_TOPICS_PUBLISHER),
            "publisher does not belong to the subscribed topic",
        ),
        (
            a_churn_delivery().with_unreliable_delivery(),
            "expected a reliable delivery",
        ),
        (
            a_churn_delivery().with_a_future_timestamp(),
            "a publication timestamp is later than its delivery",
        ),
    ];

    for (delivery, reason) in cases {
        assert_eq!(delivery.validate(), Err(reason.into()));
    }
}
