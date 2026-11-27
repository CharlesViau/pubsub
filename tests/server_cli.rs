#[path = "server_cli/environment.rs"]
mod environment;
#[path = "fixtures/server_process.rs"]
mod fixtures;

use fixtures::*;

#[tokio::test]
async fn help_exits_successfully_without_tls_files() {
    let output = run_arguments(["--help"]).await;

    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("--topic"));
}

#[tokio::test]
async fn no_arguments_exits_with_usage_instead_of_starting_an_empty_broker() {
    let output = run_arguments([]).await;

    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("--cert"));
}

#[tokio::test]
async fn a_missing_certificate_reports_its_path() {
    let fixture = a_server_process().without_certificate();

    let output = fixture.output().await;

    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("server.pem"));
}

#[tokio::test]
async fn an_invalid_private_key_fails_before_listening() {
    let fixture = a_server_process().with_invalid_private_key();

    let output = fixture.output().await;

    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid TLS identity"));
}

#[tokio::test]
async fn an_occupied_udp_address_is_reported() {
    let socket = std::net::UdpSocket::bind(LOOPBACK_ADDRESS).unwrap();
    let fixture = a_server_process().with_address(socket.local_addr().unwrap());

    let output = fixture.output().await;

    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("could not listen on"));
}

#[tokio::test]
async fn the_executable_accepts_tls_clients_and_delivers_configured_topics() {
    let fixture = a_server_process();
    let mut server = fixture.start().await;
    let mut subscriber = server.connect().await;
    let mut publisher = server.connect().await;
    subscriber.subscribe(a_topic()).await.unwrap();

    publisher.publish(a_topic(), a_payload()).await.unwrap();
    let received = complete(subscriber.receive())
        .await
        .unwrap()
        .payload
        .to_vec();
    subscriber.close().await.unwrap();
    publisher.close().await.unwrap();
    server.stop().await;

    assert_eq!(received, a_payload());
}

#[tokio::test]
async fn the_executable_requires_player_authentication_alongside_a_service() {
    let fixture = a_server_process();
    let mut server = fixture.start().await;
    let mut service = server.connect().await;
    let mut player = server.connect_player().await;
    service.subscribe(a_topic()).await.unwrap();

    let result = player.subscribe(a_topic()).await;
    player.close().await.unwrap();
    service.close().await.unwrap();
    server.stop().await;

    assert!(matches!(
        result,
        Err(communication::RequestError::AuthenticationRejected(
            communication::AuthenticationRejection::Required
        ))
    ));
}

#[tokio::test]
async fn a_blocked_subscriber_does_not_stop_delivery_or_connection_churn() {
    println!("Relay E2E: real CLI server, QUIC/TLS, and SERVICE clients");
    let fixture = a_server_process();
    println!("[setup] Temporary TLS certificates ready; using an available local port.");
    let mut server = fixture.start().await;

    let received = complete(server.exchange_while_clients_reconnect()).await;
    server.stop().await;

    assert_eq!(received, concurrent_payloads());
    println!(
        "[PASS] {} ordered messages verified while clients connected and disconnected.",
        received.len()
    );
}
