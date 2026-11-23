use crate::fixtures::broker::a_broker;
use crate::fixtures::broker_task::commands::dispatch_next;
use crate::fixtures::broker_task::support::*;
use broker::commands::NextDeliveryBatch;
use broker::domain::client::DeliveryReceipt;
use std::num::NonZeroUsize;

const BATCH_SIZE: NonZeroUsize = NonZeroUsize::new(2).unwrap();

fn next_batch(completed: Option<DeliveryReceipt>) -> NextDeliveryBatch {
    NextDeliveryBatch {
        client_id: a_client_id(),
        completed,
        max_messages: BATCH_SIZE,
    }
}

#[tokio::test]
async fn completing_a_batch_and_taking_the_next_uses_one_request() {
    let broker = start_broker(a_broker_task().with_broker(a_broker().without_pending_messages()));
    let first = broker.request(next_batch(None)).await.unwrap().unwrap();
    let (_, receipt) = first.into_parts();
    broker.request(publish(another_payload())).await.unwrap();

    let next = broker
        .request(next_batch(Some(receipt)))
        .await
        .unwrap()
        .unwrap();
    let (messages, _receipt) = next.into_parts();
    broker.stop().await;

    assert_eq!(messages[0].payload, another_payload());
}

#[tokio::test]
async fn a_cancelled_batch_reply_does_not_skip_later_admitted_publications() {
    let (handle, task) = a_broker_task().build();
    let dispatched = admit(&handle, dispatch_next());
    let abandoned = admit(&handle, next_batch(None));
    let first_publication = admit(&handle, publish(a_payload()));
    let second_publication = admit(&handle, publish(another_payload()));

    drop(abandoned);
    drop(handle);
    task.run().await;
    complete(dispatched).await.unwrap();
    let first = complete(first_publication).await.unwrap();
    let second = complete(second_publication).await.unwrap();

    assert_eq!(
        (
            first[0].message.payload.as_slice(),
            second[0].message.payload.as_slice(),
            first[0].disconnected_client_ids.as_slice(),
            second[0].disconnected_client_ids.as_slice(),
        ),
        (
            a_payload(),
            another_payload(),
            [a_client_id()].as_slice(),
            [a_client_id()].as_slice()
        ),
    );
}
