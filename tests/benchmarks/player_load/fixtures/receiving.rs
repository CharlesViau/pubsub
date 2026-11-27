use super::{ANOTHER_REASON, complete_schedule};
use crate::receives::{ReceiveFailures, receive_before};
use crate::schedule::PublicationSchedule;
use crate::sends::Sends;
use std::future::pending;
use std::time::Duration;
use tokio::time::{Instant, sleep, sleep_until};

const WINDOW: Duration = Duration::from_secs(1);
const DRAIN: Duration = Duration::from_secs(2);
const FAILURE_DELAY: Duration = Duration::from_millis(10);

pub async fn a_receive_failure_after_sending() -> (Sends, ReceiveFailures) {
    let start = Instant::now();
    let end = start + WINDOW;
    let sends = complete_schedule(PublicationSchedule::new(start, end, 2)).await;
    sleep_until(end).await;
    let result = receive_before(end + DRAIN, async {
        sleep(FAILURE_DELAY).await;
        Err::<(), &str>(ANOTHER_REASON)
    })
    .await;
    let mut failures = ReceiveFailures::default();
    failures.record("state", result.map(|_| ()));
    (sends, failures)
}

pub async fn a_completed_drain() -> ReceiveFailures {
    let result = receive_before(Instant::now() + DRAIN, pending::<Result<(), &str>>()).await;
    let mut failures = ReceiveFailures::default();
    failures.record("state", result.map(|_| ()));
    failures
}

pub async fn a_receive_error_after_the_drain_deadline() -> Result<Option<()>, &'static str> {
    receive_before(Instant::now(), async { Err(ANOTHER_REASON) }).await
}

pub async fn a_receive_error_at_the_drain_deadline() -> Result<Option<()>, &'static str> {
    let deadline = Instant::now() + DRAIN;
    receive_before(deadline, async {
        sleep_until(deadline).await;
        Err(ANOTHER_REASON)
    })
    .await
}
