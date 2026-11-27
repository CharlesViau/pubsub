use crate::fixtures::broker_task::a_broker_task;
use crate::fixtures::broker_task::support::{admit, complete, start_broker};
use crate::fixtures::client::a_client_id;
use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::publication_permissions::{a_controlled_broker, grant, publication, revoke};
use crate::fixtures::topic::a_topic_id;
use broker::commands::Disconnect;
use broker::domain::publication_errors::RequestPublishError;

#[tokio::test]
async fn a_service_grant_allows_the_next_player_request_to_dispatch_automatically() {
    let broker = start_broker(a_broker_task().with_broker(a_controlled_broker()));

    let granted = broker.request(grant()).await;
    let reports = broker.request(publication()).await.unwrap();
    let mut stopped = broker.stop().await;
    let delivered = stopped
        .take_next_message_for_client(a_client_id())
        .unwrap()
        .unwrap();

    assert_eq!(granted, Ok(true));
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].queued_client_ids, [a_client_id()]);
    assert_eq!(delivered.payload(), a_payload());
}

#[tokio::test]
async fn a_denied_publication_does_not_dispatch_the_existing_topic_backlog() {
    let broker = start_broker(a_broker_task());

    let result = broker.request(publication()).await;
    let mut stopped = broker.stop().await;
    let report = stopped
        .dispatch_next_topic_message(a_topic_id())
        .unwrap()
        .unwrap();

    assert!(matches!(
        result,
        Err(RequestPublishError::Unauthorized { .. })
    ));
    assert_eq!(report.message.payload(), another_payload());
}

#[tokio::test]
async fn a_revocation_queued_before_a_publication_takes_effect_when_the_actor_executes_it() {
    let (handle, task) = a_broker_task().with_broker(a_controlled_broker()).build();
    let granted = admit(&handle, grant());
    let revoked = admit(&handle, revoke());
    let rejected = admit(&handle, publication());
    drop(handle);

    let mut stopped = task.run().await;
    let granted = complete(granted).await;
    let revoked = complete(revoked).await;
    let rejected = complete(rejected).await;

    assert_eq!(granted, Ok(true));
    assert_eq!(revoked, Ok(true));
    assert!(matches!(
        rejected,
        Err(RequestPublishError::Unauthorized { .. })
    ));
    assert!(
        stopped
            .dispatch_next_topic_message(a_topic_id())
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn a_disconnection_queued_before_publication_invalidates_the_requester() {
    let (handle, task) = a_broker_task().with_broker(a_controlled_broker()).build();
    let granted = admit(&handle, grant());
    let disconnected = admit(
        &handle,
        Disconnect {
            client_id: a_client_id(),
        },
    );
    let rejected = admit(&handle, publication());
    drop(handle);

    task.run().await;
    complete(granted).await.unwrap();
    complete(disconnected).await;
    let rejected = complete(rejected).await;

    assert!(matches!(
        rejected,
        Err(RequestPublishError::ClientNotConnected { .. })
    ));
}

#[tokio::test]
async fn dropping_an_authorized_publication_reply_does_not_cancel_its_dispatch() {
    let (handle, task) = a_broker_task().with_broker(a_controlled_broker()).build();
    let granted = admit(&handle, grant());
    let abandoned = admit(&handle, publication());
    drop(abandoned);
    drop(handle);

    let mut stopped = task.run().await;
    complete(granted).await.unwrap();
    let delivered = stopped
        .take_next_message_for_client(a_client_id())
        .unwrap()
        .unwrap();

    assert_eq!(delivered.payload(), a_payload());
    assert!(
        stopped
            .take_next_message_for_client(a_client_id())
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn dropping_an_admitted_grant_reply_still_authorizes_the_next_publication() {
    let (handle, task) = a_broker_task().with_broker(a_controlled_broker()).build();
    let abandoned = admit(&handle, grant());
    let publication = admit(&handle, publication());
    drop(abandoned);
    drop(handle);

    task.run().await;
    let result = complete(publication).await;

    assert!(matches!(result, Ok(reports)
        if reports.len() == 1 && reports[0].queued_client_ids == [a_client_id()]));
}

#[tokio::test]
async fn dropping_an_admitted_revocation_reply_still_blocks_the_next_publication() {
    let (handle, task) = a_broker_task().with_broker(a_controlled_broker()).build();
    let granted = admit(&handle, grant());
    let abandoned = admit(&handle, revoke());
    let rejected = admit(&handle, publication());
    drop(abandoned);
    drop(handle);

    task.run().await;
    let granted = complete(granted).await;
    let rejected = complete(rejected).await;

    assert_eq!(granted, Ok(true));
    assert!(matches!(
        rejected,
        Err(RequestPublishError::Unauthorized { .. })
    ));
}
