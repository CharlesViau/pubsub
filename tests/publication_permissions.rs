#[path = "fixtures/publication_permissions/mod.rs"]
mod fixtures;

use communication::RequestError;
use communication::{PublicationPermissionRejection, PublishRejection};
use fixtures::*;

#[tokio::test]
async fn an_authenticated_player_cannot_publish_without_a_service_grant() {
    let broker = a_publication_broker().build();
    let mut player = broker.player().await;

    let published = player.publish(A_TOPIC, A_PAYLOAD).await;
    broker.close([player]).await;

    assert!(matches!(
        published,
        Err(RequestError::PublishRejected(
            PublishRejection::Unauthorized
        ))
    ));
}

#[tokio::test]
async fn a_service_grant_allows_the_target_player_to_deliver_a_publication() {
    let broker = a_publication_broker().build();
    let mut service = broker.service().await;
    let mut player = broker.player().await;
    let player_id = player
        .client_id()
        .expect("the authenticated player has an ID");
    service.subscribe(A_TOPIC).await.unwrap();

    service.grant_publication(player_id, A_TOPIC).await.unwrap();
    player.publish(A_TOPIC, A_PAYLOAD).await.unwrap();
    let delivered = complete(service.receive()).await.unwrap();
    let received = (delivered.topic_id, delivered.payload.to_vec());
    broker.close([service, player]).await;

    assert_eq!(received, (A_TOPIC, A_PAYLOAD.to_vec()));
}

#[tokio::test]
async fn a_publication_grant_does_not_authorize_another_player() {
    let broker = a_publication_broker().build();
    let mut service = broker.service().await;
    let player = broker.player().await;
    let mut another = broker.another_player().await;
    let player_id = player
        .client_id()
        .expect("the authenticated player has an ID");
    service.grant_publication(player_id, A_TOPIC).await.unwrap();

    let published = another.publish(A_TOPIC, A_PAYLOAD).await;
    broker.close([service, player, another]).await;

    assert!(matches!(
        published,
        Err(RequestError::PublishRejected(
            PublishRejection::Unauthorized
        ))
    ));
}

#[tokio::test]
async fn a_publication_grant_does_not_authorize_another_topic() {
    let broker = a_publication_broker().with_topic(ANOTHER_TOPIC).build();
    let mut service = broker.service().await;
    let mut player = broker.player().await;
    let player_id = player
        .client_id()
        .expect("the authenticated player has an ID");
    service.grant_publication(player_id, A_TOPIC).await.unwrap();

    let published = player.publish(ANOTHER_TOPIC, A_PAYLOAD).await;
    broker.close([service, player]).await;

    assert!(matches!(
        published,
        Err(RequestError::PublishRejected(
            PublishRejection::Unauthorized
        ))
    ));
}

#[tokio::test]
async fn a_player_cannot_grant_itself_publication_permission() {
    let broker = a_publication_broker().build();
    let mut player = broker.player().await;
    let player_id = player
        .client_id()
        .expect("the authenticated player has an ID");

    let granted = player.grant_publication(player_id, A_TOPIC).await;
    let published = player.publish(A_TOPIC, A_PAYLOAD).await;
    broker.close([player]).await;

    assert!(matches!(
        granted,
        Err(RequestError::PublicationPermissionRejected(
            PublicationPermissionRejection::Unauthorized
        ))
    ));
    assert!(matches!(
        published,
        Err(RequestError::PublishRejected(
            PublishRejection::Unauthorized
        ))
    ));
}

#[tokio::test]
async fn a_player_cannot_revoke_another_players_publication_permission() {
    let broker = a_publication_broker().build();
    let mut service = broker.service().await;
    let mut player = broker.player().await;
    let mut another = broker.another_player().await;
    let player_id = player
        .client_id()
        .expect("the authenticated player has an ID");
    service.grant_publication(player_id, A_TOPIC).await.unwrap();

    let revoked = another.revoke_publication(player_id, A_TOPIC).await;
    let published = player.publish(A_TOPIC, A_PAYLOAD).await;
    broker.close([service, player, another]).await;

    assert!(matches!(
        revoked,
        Err(RequestError::PublicationPermissionRejected(
            PublicationPermissionRejection::Unauthorized
        ))
    ));
    assert!(published.is_ok());
}

#[tokio::test]
async fn revoking_a_grant_prevents_the_players_next_publication() {
    let broker = a_publication_broker().build();
    let mut service = broker.service().await;
    let mut player = broker.player().await;
    let player_id = player
        .client_id()
        .expect("the authenticated player has an ID");
    service.grant_publication(player_id, A_TOPIC).await.unwrap();
    player.publish(A_TOPIC, A_PAYLOAD).await.unwrap();

    service
        .revoke_publication(player_id, A_TOPIC)
        .await
        .unwrap();
    let published = player.publish(A_TOPIC, A_PAYLOAD).await;
    broker.close([service, player]).await;

    assert!(matches!(
        published,
        Err(RequestError::PublishRejected(
            PublishRejection::Unauthorized
        ))
    ));
}

#[tokio::test]
async fn reconnecting_the_same_player_identity_requires_a_new_publication_grant() {
    let broker = a_publication_broker().build();
    let mut service = broker.service().await;
    let mut original = broker.player().await;
    let original_id = original
        .client_id()
        .expect("the authenticated player has an ID");
    service
        .grant_publication(original_id, A_TOPIC)
        .await
        .unwrap();
    original.publish(A_TOPIC, A_PAYLOAD).await.unwrap();
    complete(original.close()).await.unwrap();

    let mut reconnected = broker.player().await;
    let new_id = reconnected
        .client_id()
        .expect("the reconnected player has an ID");
    let published = reconnected.publish(A_TOPIC, A_PAYLOAD).await;
    broker.close([service, reconnected]).await;

    assert_ne!(new_id, original_id);
    assert!(matches!(
        published,
        Err(RequestError::PublishRejected(
            PublishRejection::Unauthorized
        ))
    ));
}

#[tokio::test]
async fn a_service_cannot_grant_publication_on_an_unregistered_topic() {
    let broker = a_publication_broker().build();
    let mut service = broker.service().await;
    let player = broker.player().await;
    let player_id = player
        .client_id()
        .expect("the authenticated player has an ID");

    let granted = service.grant_publication(player_id, ANOTHER_TOPIC).await;
    broker.close([service, player]).await;

    assert!(matches!(
        granted,
        Err(RequestError::PublicationPermissionRejected(
            PublicationPermissionRejection::TopicNotRegistered
        ))
    ));
}

#[tokio::test]
async fn a_service_cannot_grant_publication_to_a_disconnected_player() {
    let broker = a_publication_broker().build();
    let mut service = broker.service().await;
    let player = broker.player().await;
    let player_id = player
        .client_id()
        .expect("the authenticated player has an ID");
    complete(player.close()).await.unwrap();

    let granted = service.grant_publication(player_id, A_TOPIC).await;
    broker.close([service]).await;

    assert!(matches!(
        granted,
        Err(RequestError::PublicationPermissionRejected(
            PublicationPermissionRejection::ClientNotConnected
        ))
    ));
}

#[tokio::test]
async fn a_service_can_publish_on_every_registered_topic_without_player_grants() {
    let broker = a_publication_broker().with_topic(ANOTHER_TOPIC).build();
    let mut service = broker.service().await;

    let first = service.publish(A_TOPIC, A_PAYLOAD).await;
    let second = service.publish(ANOTHER_TOPIC, A_PAYLOAD).await;
    broker.close([service]).await;

    assert!(first.is_ok());
    assert!(second.is_ok());
}
