use crate::fixtures::authentication::{ACCESS_TOKEN, TestAuthenticationGateway};
use crate::fixtures::client::a_client_id;
use crate::fixtures::quic::within_timeout;
use crate::request_handler::SessionRefresher;
use authentication::AuthenticatedIdentity;
use broker::{
    ClientId, ClientIdentityRefresher, IdentityRefreshFuture, IdentityRefreshResult,
    IdentityRefreshSubmissionError,
};
use broker_fixtures::authentication::an_authenticated_identity;
use communication::AuthenticationRejection;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

type Submission = Result<IdentityRefreshResult, IdentityRefreshSubmissionError>;

pub fn a_session_refresh(outcome: Submission) -> RefreshExchange {
    let identity = an_authenticated_identity();
    let renewed = AuthenticatedIdentity::new(
        identity.issuer(),
        identity.subject(),
        identity.expires_at() + Duration::from_secs(600),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let updater = Arc::new(ControlledIdentityRefresher {
        outcome,
        release: Notify::new(),
        committed: Mutex::new(None),
    });
    let gateway = Arc::new(TestAuthenticationGateway {
        result: Ok(renewed.clone()),
    });
    let (session, expiry) =
        SessionRefresher::new(gateway, updater.clone(), a_client_id(), identity, deadline);
    RefreshExchange {
        session,
        expiry,
        updater,
        renewed,
        deadline,
    }
}

pub struct RefreshExchange {
    pub session: SessionRefresher,
    pub expiry: watch::Receiver<Instant>,
    pub updater: Arc<ControlledIdentityRefresher>,
    pub deadline: Instant,
    renewed: AuthenticatedIdentity,
}

impl RefreshExchange {
    pub fn identity_was_committed(&self) -> bool {
        self.updater.committed.lock().unwrap().as_ref()
            == Some(&(a_client_id(), self.renewed.clone()))
    }
}

pub struct ControlledIdentityRefresher {
    outcome: Submission,
    release: Notify,
    committed: Mutex<Option<(ClientId, AuthenticatedIdentity)>>,
}

impl ControlledIdentityRefresher {
    pub fn finish(&self) {
        self.release.notify_one();
    }
}

impl ClientIdentityRefresher for ControlledIdentityRefresher {
    fn refresh_identity(
        &self,
        client_id: ClientId,
        identity: AuthenticatedIdentity,
    ) -> IdentityRefreshFuture<'_> {
        Box::pin(async move {
            self.release.notified().await;
            if self.outcome == Ok(Ok(())) {
                *self.committed.lock().unwrap() = Some((client_id, identity));
            }
            self.outcome
        })
    }
}

pub async fn rejected_refresh(outcome: Submission) -> (Result<(), AuthenticationRejection>, bool) {
    let exchange = a_session_refresh(outcome);
    exchange.updater.finish();
    let result = within_timeout(exchange.session.refresh(ACCESS_TOKEN)).await;
    (result, *exchange.expiry.borrow() == exchange.deadline)
}

pub async fn is_pending<F: Future>(mut future: Pin<&mut F>) -> bool {
    poll_fn(|context| Poll::Ready(future.as_mut().poll(context).is_pending())).await
}
