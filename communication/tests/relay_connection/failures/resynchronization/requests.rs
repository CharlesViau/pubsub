use crate::fixtures::scripted_server::a_scripted_server;
use crate::fixtures::{a_topic_id, within_timeout};
use communication::RequestError;

#[tokio::test]
async fn a_pending_request_reports_that_the_server_requires_resynchronization() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(client.subscribe(a_topic_id()), async {
            peer.request_id().await;
            peer.require_resynchronization();
        })
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::ResynchronizationRequired)
    ));
}

#[tokio::test]
async fn a_later_request_preserves_the_resynchronization_reason() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let _ = within_timeout(async {
        tokio::join!(client.subscribe(a_topic_id()), async {
            peer.request_id().await;
            peer.require_resynchronization();
        })
    })
    .await;
    let next_request = client.unsubscribe(a_topic_id()).await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        next_request,
        Err(RequestError::ResynchronizationRequired)
    ));
}
