use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::task::Poll;

/// One relay's part of an operation addressed to every relay.
pub(super) type Exchange<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Runs every exchange at once and returns the outcomes in the order given,
/// so an operation on the whole group takes as long as its slowest relay
/// instead of the sum of all of them.
pub(super) async fn join_all<T: Send>(mut exchanges: Vec<Exchange<'_, T>>) -> Vec<T> {
    let mut outcomes: Vec<Option<T>> = exchanges.iter().map(|_| None).collect();
    poll_fn(|context| {
        let mut waiting = false;
        for (exchange, outcome) in exchanges.iter_mut().zip(&mut outcomes) {
            if outcome.is_some() {
                continue;
            }
            match exchange.as_mut().poll(context) {
                Poll::Ready(value) => *outcome = Some(value),
                Poll::Pending => waiting = true,
            }
        }
        if waiting {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
    outcomes.into_iter().flatten().collect()
}
