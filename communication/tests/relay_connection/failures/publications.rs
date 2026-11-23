use crate::fixtures::scripted_server::{a_reply, a_scripted_server};
use crate::fixtures::{a_payload, a_topic_id, within_timeout};
use communication::RequestError;
use protocol::{Packet, PublishRejection};

#[tokio::test]
async fn an_unauthorized_publication_reports_its_rejection_and_keeps_the_connection_usable() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (rejected, _) = within_timeout(async {
        tokio::join!(
            client.publish(a_topic_id(), a_payload()),
            peer.respond(
                a_reply().with_packet(Packet::PublishRejected(PublishRejection::Unauthorized))
            )
        )
    })
    .await;
    let (accepted, _) = within_timeout(async {
        tokio::join!(client.subscribe(a_topic_id()), peer.respond(a_reply()))
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        rejected,
        Err(RequestError::PublishRejected(
            PublishRejection::Unauthorized
        ))
    ));
    assert!(accepted.is_ok());
}

#[tokio::test]
async fn a_publication_reports_that_the_client_is_not_connected() {
    let server = a_scripted_server().build();
    let (mut client, mut peer) = server.connect().await;

    let (result, _) = within_timeout(async {
        tokio::join!(
            client.publish(a_topic_id(), a_payload()),
            peer.respond(a_reply().with_packet(Packet::PublishRejected(
                PublishRejection::ClientNotConnected
            )))
        )
    })
    .await;
    client.close().await.unwrap();
    server.shutdown().await;

    assert!(matches!(
        result,
        Err(RequestError::PublishRejected(
            PublishRejection::ClientNotConnected
        ))
    ));
}
