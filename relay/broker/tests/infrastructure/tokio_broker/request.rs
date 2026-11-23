use crate::fixtures::broker_request::{a_full_request_queue, is_pending, within_timeout};
use crate::fixtures::broker_task::support::*;
use broker::commands::Publish;
use broker::infrastructure::tokio_broker::BrokerRequestError;
use std::pin::pin;
use tokio::sync::mpsc::error::{SendError, TrySendError};

#[tokio::test]
async fn request_waits_for_capacity_then_returns_the_executed_command_result() {
    let (handle, task) = a_full_request_queue();

    let (waited, reports, running) = {
        let mut request = pin!(handle.request(publish(another_payload())));
        let waited = is_pending(request.as_mut()).await;
        let running = tokio::spawn(task.run());
        (waited, complete(request).await.unwrap(), running)
    };
    drop(handle);
    let mut broker = complete(running).await;
    let deliveries = [next_delivery(&mut broker), next_delivery(&mut broker)];

    assert_eq!(
        (
            waited,
            reports[0].queued_client_ids.as_slice(),
            deliveries
                .each_ref()
                .map(|message| message.payload.as_slice())
        ),
        (
            true,
            [a_client_id()].as_slice(),
            [a_payload(), another_payload()]
        )
    );
}

#[tokio::test]
async fn try_request_returns_the_executed_command_result() {
    let running = a_broker_task().without_messages().build_running();

    let reports = complete(running.handle().try_request(publish(a_payload())))
        .await
        .unwrap();
    let mut broker = complete(running.shutdown()).await;
    let delivery = next_delivery(&mut broker);

    assert_eq!(
        (
            reports[0].queued_client_ids.as_slice(),
            delivery.payload.as_slice()
        ),
        ([a_client_id()].as_slice(), a_payload())
    );
}

#[tokio::test]
async fn try_request_returns_the_original_command_without_waiting_when_full() {
    let (handle, _task) = a_full_request_queue();
    let command = publish(another_payload());
    let allocation = command.message.payload.as_ptr();

    let result = within_timeout(handle.try_request(command)).await;

    assert!(
        matches!(result, Err(BrokerRequestError::NotAdmitted(TrySendError::Full(Publish { message })))
        if message.payload.as_ptr() == allocation && message.payload == another_payload())
    );
}

#[tokio::test]
async fn both_request_modes_return_the_original_command_when_closed() {
    let (handle, task) = a_broker_task().build();
    drop(task);
    let waiting = publish(a_payload());
    let immediate = publish(another_payload());
    let waiting_allocation = waiting.message.payload.as_ptr();
    let immediate_allocation = immediate.message.payload.as_ptr();

    let waiting = within_timeout(handle.request(waiting)).await;
    let immediate = within_timeout(handle.try_request(immediate)).await;

    assert_eq!(
        (
            matches!(waiting, Err(BrokerRequestError::NotAdmitted(SendError(Publish { message })))
                if message.payload.as_ptr() == waiting_allocation && message.payload == a_payload()),
            matches!(immediate, Err(BrokerRequestError::NotAdmitted(TrySendError::Closed(Publish { message })))
                if message.payload.as_ptr() == immediate_allocation && message.payload == another_payload()),
        ),
        (true, true)
    );
}

#[tokio::test]
async fn both_request_modes_report_an_unknown_outcome_after_admission_loses_its_reply() {
    let (handle, task) = a_broker_task().build();
    let mut waiting = pin!(handle.request(publish(a_payload())));
    let mut immediate = pin!(handle.try_request(publish(another_payload())));
    let admitted = [
        is_pending(waiting.as_mut()).await,
        is_pending(immediate.as_mut()).await,
    ];

    drop(task);
    let waiting = within_timeout(waiting).await;
    let immediate = within_timeout(immediate).await;

    assert_eq!(
        (
            admitted,
            matches!(waiting, Err(BrokerRequestError::OutcomeUnknown)),
            matches!(immediate, Err(BrokerRequestError::OutcomeUnknown))
        ),
        ([true, true], true, true)
    );
}

#[tokio::test]
async fn neither_request_mode_submits_a_command_before_its_first_poll() {
    let (handle, task) = a_broker_task().without_messages().build();

    drop(handle.request(publish(a_payload())));
    drop(handle.try_request(publish(another_payload())));
    drop(handle);
    let mut broker = complete(tokio::spawn(task.run())).await;
    let delivery = broker.take_next_message_for_client(a_client_id()).unwrap();

    assert!(delivery.is_none());
}

#[tokio::test]
async fn cancelling_a_request_waiting_for_capacity_does_not_submit_it() {
    let (handle, task) = a_full_request_queue();

    let waited = {
        let mut request = pin!(handle.request(publish(another_payload())));
        is_pending(request.as_mut()).await
    };
    drop(handle);
    let mut broker = complete(tokio::spawn(task.run())).await;
    let first = next_delivery(&mut broker);
    let remaining = broker.take_next_message_for_client(a_client_id()).unwrap();

    assert_eq!(
        (waited, first.payload.as_slice(), remaining.is_none()),
        (true, a_payload(), true)
    );
}

#[tokio::test]
async fn cancelling_either_request_mode_after_admission_keeps_the_command_executable() {
    let (handle, task) = a_broker_task().without_messages().build();

    let admitted = {
        let mut waiting = pin!(handle.request(publish(a_payload())));
        let mut immediate = pin!(handle.try_request(publish(another_payload())));
        [
            is_pending(waiting.as_mut()).await,
            is_pending(immediate.as_mut()).await,
        ]
    };
    drop(handle);
    let mut broker = complete(tokio::spawn(task.run())).await;
    let deliveries = [next_delivery(&mut broker), next_delivery(&mut broker)];
    let remaining = broker.take_next_message_for_client(a_client_id()).unwrap();

    assert_eq!(
        (
            admitted,
            deliveries
                .each_ref()
                .map(|message| message.payload.as_slice()),
            remaining.is_none()
        ),
        ([true, true], [a_payload(), another_payload()], true)
    );
}
