use crate::quic::acceptor::wait_for_expiration;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{Instant, advance, sleep_until};

pub async fn expiration_polls_around_a_refresh() -> (bool, bool, bool) {
    let old_deadline = Instant::now() + Duration::from_secs(1);
    let renewed_deadline = old_deadline + Duration::from_secs(60);
    let (sender, receiver) = watch::channel(old_deadline);
    let mut expiration = pin!(wait_for_expiration(Some(receiver)));
    let initially_pending =
        poll_fn(|context| Poll::Ready(expiration.as_mut().poll(context).is_pending())).await;
    sender.send_replace(renewed_deadline);
    advance(Duration::from_secs(1)).await;
    sleep_until(old_deadline).await;
    let premature =
        poll_fn(|context| Poll::Ready(expiration.as_mut().poll(context).is_ready())).await;
    if premature {
        return (initially_pending, premature, false);
    }
    sleep_until(renewed_deadline).await;
    let expired =
        poll_fn(|context| Poll::Ready(expiration.as_mut().poll(context).is_ready())).await;
    (initially_pending, premature, expired)
}
