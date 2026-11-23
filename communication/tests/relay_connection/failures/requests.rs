use crate::fixtures::scripted_server::{REQUEST_TIMEOUT, a_scripted_server};
use crate::fixtures::{a_topic_id, within_timeout};
use communication::RequestError;
use communication::quic::ConnectionError;

#[tokio::test]
async fn an_unanswered_request_times_out_and_closes_the_connection() {
    let server = a_scripted_server()
        .with_request_timeout(REQUEST_TIMEOUT)
        .build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) =
        within_timeout(async { tokio::join!(client.subscribe(a_topic_id()), peer.request_id()) })
            .await;
    let closure = peer.closed().await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(result, Err(RequestError::TimedOut)));
    assert!(matches!(closure, ConnectionError::ApplicationClosed(_)));
}

#[tokio::test]
async fn cancelling_an_observed_request_closes_the_connection_and_prevents_reuse() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    {
        let request = client.subscribe(a_topic_id());
        tokio::pin!(request);
        tokio::select! {
            biased;
            result = &mut request => panic!("the peer has not replied: {result:?}"),
            _ = peer.request_id() => {}
        }
    }
    let closure = peer.closed().await;
    let retry = within_timeout(client.subscribe(a_topic_id())).await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(closure, ConnectionError::ApplicationClosed(_)));
    assert!(retry.is_err());
}
