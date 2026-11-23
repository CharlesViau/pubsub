use crate::fixtures::broker::a_broker;
use crate::fixtures::broker_task::commands::subscribe;
use crate::fixtures::broker_task::support::*;
use crate::fixtures::delivery_queue::{a_client_with_its_delivery_queue, collected_payloads};
use broker::commands::ConnectClient;

#[tokio::test]
async fn a_connection_collects_a_routed_publication_without_asking_the_broker() {
    let broker =
        start_broker(a_broker_task().with_broker(a_broker().without_messages().without_clients()));
    let queued = a_client_with_its_delivery_queue();
    broker
        .request(ConnectClient {
            client: queued.client,
        })
        .await;
    broker.request(subscribe()).await.unwrap();
    broker.request(publish(a_payload())).await.unwrap();
    let _stopped = broker.stop().await;

    let payloads = collected_payloads(&queued.deliveries);

    assert_eq!(payloads, [a_payload()]);
}
