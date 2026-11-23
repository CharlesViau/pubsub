//! Requests and delivery work use separate queues, so neither can occupy the
//! slots the other needs.

use broker::commands::{CaptureClientConnections, RegisterTopic};
use broker::domain::topic::TopicId;
use broker::{Broker, CommandInbox, channel};
use std::num::NonZeroUsize;
use std::time::Duration;
use tokio::sync::mpsc::error::TrySendError;

const A_SHORT_WAIT: Duration = Duration::from_millis(50);

fn a_request() -> RegisterTopic {
    RegisterTopic {
        topic_id: TopicId(1),
        max_pending_messages: 1,
    }
}

fn capacity(commands: usize) -> NonZeroUsize {
    NonZeroUsize::new(commands).unwrap()
}

#[tokio::test]
async fn delivery_work_is_admitted_while_the_request_queue_is_full() {
    let (handle, _inbox) = channel(capacity(1));
    let _queued = handle.try_send(a_request()).unwrap();

    let another_request = handle.try_send(a_request());
    let delivery = handle.send_delivery(CaptureClientConnections).await;

    assert!(matches!(
        (another_request, delivery),
        (Err(TrySendError::Full(_)), Ok(_))
    ));
}

#[tokio::test]
async fn requests_are_admitted_while_the_delivery_queue_is_full() {
    let (handle, _inbox) = channel(capacity(1));
    let _queued = handle
        .send_delivery(CaptureClientConnections)
        .await
        .unwrap();

    let another_delivery =
        tokio::time::timeout(A_SHORT_WAIT, handle.send_delivery(CaptureClientConnections)).await;
    let request = handle.try_send(a_request());

    assert!(another_delivery.is_err(), "the delivery queue has one slot");
    assert!(request.is_ok());
}

#[tokio::test]
async fn the_inbox_serves_both_queues_and_ends_once_both_are_empty_and_closed() {
    let (handle, mut inbox) = channel(capacity(4));
    let mut broker = Broker::default();
    let request = handle.try_send(a_request()).unwrap();
    let delivery = handle
        .send_delivery(CaptureClientConnections)
        .await
        .unwrap();
    drop(handle);

    let mut served = 0;
    while let Some(command) = inbox.receive().await {
        command.execute(&mut broker);
        served += 1;
    }

    assert_eq!(
        (served, request.await.is_ok(), delivery.await.is_ok()),
        (2, true, true)
    );
}

#[tokio::test]
async fn neither_queue_starves_the_other_when_both_have_work() {
    const COMMANDS_PER_QUEUE: usize = 64;
    let (handle, mut inbox) = channel(capacity(COMMANDS_PER_QUEUE));
    let mut broker = Broker::default();
    let mut deliveries = Vec::new();
    for _ in 0..COMMANDS_PER_QUEUE {
        handle.try_send(a_request()).unwrap();
        deliveries.push(
            handle
                .send_delivery(CaptureClientConnections)
                .await
                .unwrap(),
        );
    }

    // Serve half of everything queued; a fair inbox has reached into both.
    for _ in 0..COMMANDS_PER_QUEUE {
        inbox.receive().await.unwrap().execute(&mut broker);
    }
    let deliveries_served = deliveries
        .iter_mut()
        .map(|reply| reply.try_recv().is_ok())
        .filter(|served| *served)
        .count();

    assert!(
        (1..COMMANDS_PER_QUEUE).contains(&deliveries_served),
        "{deliveries_served} of {COMMANDS_PER_QUEUE} served commands were deliveries"
    );
}
