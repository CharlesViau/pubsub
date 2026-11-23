mod fixtures;

use authentication::{OidcAuthenticationGateway, OidcConfig};
use fixtures::{A_PAYLOAD, A_TOPIC, AUDIENCE, KeycloakServer, TestBroker};
use std::sync::Arc;

#[tokio::test]
#[ignore = "requires Docker and a pulled Keycloak image"]
async fn a_real_keycloak_access_token_admits_a_player_without_service_permissions() {
    let keycloak = KeycloakServer::start().await.unwrap();
    let mut config = OidcConfig::new(keycloak.issuer(), AUDIENCE);
    config.allow_loopback_http = true;
    let gateway = Arc::new(OidcAuthenticationGateway::discover(config).await.unwrap());
    let token = keycloak.access_token().await.unwrap();
    let broker = TestBroker::start(gateway).unwrap();

    let mut player = broker.connect(token).await.unwrap();
    let publication = player.publish(A_TOPIC, A_PAYLOAD).await;
    let subscription = player.subscribe(A_TOPIC).await;
    player.close().await.unwrap();
    broker.close().await.unwrap();
    keycloak.close().unwrap();

    assert!(matches!(
        (publication, subscription),
        (
            Err(communication::RequestError::PublishRejected(
                communication::PublishRejection::Unauthorized
            )),
            Err(communication::RequestError::SubscriptionRejected(
                communication::SubscriptionRejection::Unauthorized
            ))
        )
    ));
}

#[tokio::test]
#[ignore = "requires Docker and a pulled Keycloak image"]
async fn a_keycloak_token_for_another_audience_cannot_connect_to_the_broker() {
    let keycloak = KeycloakServer::start().await.unwrap();
    let mut config = OidcConfig::new(keycloak.issuer(), "another-resource");
    config.allow_loopback_http = true;
    let gateway = Arc::new(OidcAuthenticationGateway::discover(config).await.unwrap());
    let token = keycloak.access_token().await.unwrap();
    let broker = TestBroker::start(gateway).unwrap();

    let connection = broker.connect(token).await;
    broker.close().await.unwrap();
    keycloak.close().unwrap();

    assert!(matches!(
        connection,
        Err(communication::ConnectError::Authentication(
            communication::RequestError::AuthenticationRejected(
                communication::AuthenticationRejection::InvalidCredentials
            )
        ))
    ));
}
