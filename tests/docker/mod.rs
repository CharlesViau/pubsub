mod fixtures;

use fixtures::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker and a built PUBSUB_DOCKER_IMAGE"]
async fn the_container_delivers_over_tls_and_stops_cleanly() {
    let server = a_docker_server().unwrap();
    let mut subscriber = server.connect().await.unwrap();
    let mut publisher = server.connect().await.unwrap();

    complete(subscriber.subscribe(A_TOPIC)).await.unwrap();
    complete(publisher.publish(A_TOPIC, A_PAYLOAD))
        .await
        .unwrap();
    let delivered = complete(subscriber.receive())
        .await
        .unwrap()
        .payload
        .to_vec();
    let exit_code = server.stop().unwrap();
    let disconnected = complete(subscriber.receive()).await.is_err();
    complete(publisher.close()).await.unwrap();
    complete(subscriber.close()).await.unwrap();
    server.remove().unwrap();

    assert_eq!(delivered, A_PAYLOAD);
    assert_eq!(exit_code, 0);
    assert!(disconnected);
}
