use super::TestIssuer;
use authentication::OidcConfig;
use std::future::{Future, poll_fn};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use tokio::sync::Notify;

const REFRESH_TEST_TIMEOUT: Duration = Duration::from_secs(5);

pub fn blocked_refresh_configuration(issuer: &TestIssuer) -> OidcConfig {
    let mut config = crate::fixtures::configuration(issuer);
    config.minimum_refresh_interval = config.key_cache_ttl;
    config.request_timeout = config.key_cache_ttl;
    config
}

pub async fn within_refresh_timeout<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(REFRESH_TEST_TIMEOUT, operation)
        .await
        .expect("the signing-key refresh operation completes")
}

pub async fn poll_pending(operation: &mut (impl Future + Unpin)) -> bool {
    poll_fn(|context| {
        Poll::Ready(
            std::pin::Pin::new(&mut *operation)
                .poll(context)
                .is_pending(),
        )
    })
    .await
}

#[derive(Clone)]
pub struct KeyResponseGate {
    state: Arc<GateState>,
}

struct GateState {
    requested: Notify,
    released: Notify,
}

impl KeyResponseGate {
    pub(super) fn new() -> Self {
        Self {
            state: Arc::new(GateState {
                requested: Notify::new(),
                released: Notify::new(),
            }),
        }
    }

    pub async fn wait_for_request(&self, operation: &mut (impl Future + Unpin)) {
        within_refresh_timeout(async {
            tokio::select! {
                _ = self.state.requested.notified() => {}
                _ = operation => panic!("authentication completed before the blocked key response"),
            }
        })
        .await;
    }

    pub fn release(&self) {
        self.state.released.notify_one();
    }

    pub(super) async fn wait_for_release(&self) {
        self.state.requested.notify_one();
        self.state.released.notified().await;
    }
}
