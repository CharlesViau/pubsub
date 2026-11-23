use crate::fixtures::broker_task::support::complete;
use crate::fixtures::broker_task::{a_broker_task, a_full_subscription_channel};
use crate::fixtures::game_broker::{PLAYER, SERVICE, a_game_broker, connect_player};
use broker::application::disconnections::{ClientDisconnector, DisconnectionSubmissionError};
use broker::{ClientDisconnectionError, RunningBroker};
use std::future::{Future, poll_fn};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;
use tokio::time::timeout;

const SUBMISSION_TIMEOUT: Duration = Duration::from_secs(5);
const COMMAND_CAPACITY: NonZeroUsize = NonZeroUsize::new(4).unwrap();

fn a_running_game_with_a_player() -> RunningBroker {
    let mut broker = a_game_broker();
    connect_player(&mut broker, PLAYER);
    RunningBroker::start(broker, COMMAND_CAPACITY)
}

#[tokio::test]
async fn a_running_broker_disconnects_a_player_once_for_a_service() {
    let running = a_running_game_with_a_player();

    let results = [
        complete(running.handle().disconnect_client(SERVICE, PLAYER)).await,
        complete(running.handle().disconnect_client(SERVICE, PLAYER)).await,
    ];
    complete(running.shutdown()).await;

    assert_eq!(
        results,
        [
            Ok(()),
            Err(ClientDisconnectionError::ClientNotConnected(PLAYER))
        ]
    );
}

#[tokio::test]
async fn disconnecting_reports_a_full_command_queue_without_waiting_for_capacity() {
    let (handle, _task) = a_full_subscription_channel();

    let result = timeout(
        SUBMISSION_TIMEOUT,
        handle.disconnect_client(SERVICE, PLAYER),
    )
    .await
    .expect("disconnection admission timed out");

    assert_eq!(result, Err(DisconnectionSubmissionError::CommandQueueFull));
}

#[tokio::test]
async fn disconnecting_reports_a_closed_broker() {
    let (handle, task) = a_broker_task().build();
    drop(task);

    let result = timeout(
        SUBMISSION_TIMEOUT,
        handle.disconnect_client(SERVICE, PLAYER),
    )
    .await
    .expect("disconnection admission timed out");

    assert_eq!(result, Err(DisconnectionSubmissionError::BrokerClosed));
}

#[tokio::test]
async fn disconnecting_reports_an_unknown_outcome_when_the_reply_is_lost() {
    let (handle, task) = a_broker_task().build();
    let mut request = pin!(handle.disconnect_client(SERVICE, PLAYER));

    let was_pending =
        poll_fn(|context| Poll::Ready(request.as_mut().poll(context).is_pending())).await;
    drop(task);
    let result = timeout(SUBMISSION_TIMEOUT, request)
        .await
        .expect("disconnection response timed out");

    assert!(was_pending);
    assert_eq!(result, Err(DisconnectionSubmissionError::OutcomeUnknown));
}
