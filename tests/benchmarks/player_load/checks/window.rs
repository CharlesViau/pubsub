use super::{DRAIN, Window, publication_period, receive_before};
use std::time::Duration;
use tokio::time::{Instant, advance, sleep_until};

const MEASURED_WINDOW: Duration = Duration::from_secs(1);
const TIMER_DELAY: Duration = Duration::from_micros(750);
const DELIVERY_DELAY: Duration = Duration::from_millis(2);

fn a_window() -> Window {
    let start = Instant::now();
    Window {
        epoch: start,
        start,
        end: start + MEASURED_WINDOW,
        final_tick_allowance: publication_period(20),
    }
}

#[tokio::test(start_paused = true)]
async fn a_delayed_final_send_keeps_its_actual_delivery_latency() {
    let window = a_window();
    advance(MEASURED_WINDOW + TIMER_DELAY).await;
    let payload = window.stamp();

    advance(DELIVERY_DELAY).await;
    let delay = window.delay_of(&payload);

    assert_eq!(delay, Some(DELIVERY_DELAY));
}

#[tokio::test(start_paused = true)]
async fn publications_after_the_final_tick_allowance_are_not_counted() {
    let window = a_window();
    advance(MEASURED_WINDOW + window.final_tick_allowance).await;

    let delay = window.delay_of(&window.stamp());

    assert_eq!(delay, None);
}

#[tokio::test(start_paused = true)]
async fn the_drain_keeps_waiting_for_a_delayed_final_publication() {
    let window = a_window();
    let arrival = window.end + DRAIN + window.final_tick_allowance / 2;

    let received = receive_before(window.drain_deadline(), async {
        sleep_until(arrival).await;
        Ok::<_, &'static str>(())
    })
    .await;

    assert_eq!(received, Ok(Some(())));
}
