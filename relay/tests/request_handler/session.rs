#[path = "../fixtures/request_handler/session.rs"]
mod fixtures;

use crate::fixtures::authentication::ACCESS_TOKEN;
use crate::fixtures::client::a_client_id;
use crate::fixtures::quic::within_timeout;
use broker::{IdentityRefreshError, IdentityRefreshSubmissionError};
use communication::AuthenticationRejection;
use fixtures::{a_session_refresh, is_pending, rejected_refresh};
use std::pin::pin;

#[tokio::test]
async fn a_refresh_submission_failure_preserves_the_previous_deadline() {
    let mut observed = Vec::new();
    for error in [
        IdentityRefreshSubmissionError::BrokerClosed,
        IdentityRefreshSubmissionError::OutcomeUnknown,
    ] {
        observed.push(rejected_refresh(Err(error)).await);
    }

    assert_eq!(
        observed,
        [(Err(AuthenticationRejection::Unavailable), true); 2]
    );
}

#[tokio::test]
async fn a_rejected_identity_update_preserves_the_previous_deadline() {
    let mut observed = Vec::new();
    for error in [
        IdentityRefreshError::ClientNotConnected(a_client_id()),
        IdentityRefreshError::IdentityMismatch(a_client_id()),
    ] {
        observed.push(rejected_refresh(Ok(Err(error))).await);
    }

    assert_eq!(
        observed,
        [(Err(AuthenticationRejection::InvalidCredentials), true); 2]
    );
}

#[tokio::test]
async fn the_identity_is_committed_before_the_session_deadline_changes() {
    let exchange = a_session_refresh(Ok(Ok(())));
    let mut refresh = pin!(exchange.session.refresh(ACCESS_TOKEN));

    let pending = is_pending(refresh.as_mut()).await;
    let unchanged_while_pending = *exchange.expiry.borrow() == exchange.deadline;
    let uncommitted_while_pending = !exchange.identity_was_committed();
    exchange.updater.finish();
    let result = within_timeout(refresh).await;

    assert_eq!(
        (
            pending && unchanged_while_pending && uncommitted_while_pending,
            result,
            exchange.identity_was_committed(),
            *exchange.expiry.borrow() > exchange.deadline
        ),
        (true, Ok(()), true, true)
    );
}
