use crate::fixtures::authentication::an_authenticated_identity;
use crate::fixtures::broker_request::{is_pending, within_timeout};
use crate::fixtures::broker_task::a_broker_task;
use crate::fixtures::client::a_client_id;
use broker::{ClientIdentityRefresher, IdentityRefreshSubmissionError};
use std::pin::pin;

#[tokio::test]
async fn identity_refresh_reports_a_closed_broker_before_admission() {
    let (handle, task) = a_broker_task().build();
    drop(task);

    let result =
        within_timeout(handle.refresh_identity(a_client_id(), an_authenticated_identity())).await;

    assert_eq!(result, Err(IdentityRefreshSubmissionError::BrokerClosed));
}

#[tokio::test]
async fn identity_refresh_reports_an_unknown_outcome_when_its_reply_is_lost() {
    let (handle, task) = a_broker_task().build();
    let mut refresh = pin!(handle.refresh_identity(a_client_id(), an_authenticated_identity()));

    let admitted = is_pending(refresh.as_mut()).await;
    drop(task);
    let result = within_timeout(refresh).await;

    assert_eq!(
        (admitted, result),
        (true, Err(IdentityRefreshSubmissionError::OutcomeUnknown))
    );
}
