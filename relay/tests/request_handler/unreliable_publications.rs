use crate::fixtures::client::another_client_id;
use crate::fixtures::quic::within_timeout;
use crate::fixtures::request_handler::unreliable_publications::*;
use crate::fixtures::topic::a_topic_id;

#[tokio::test]
async fn an_ungranted_player_datagram_is_rejected_without_mutating_the_broker() {
    let (handler, running) = an_ungranted_datagram_handler();

    let outcome = within_timeout(
        handler.handle_unreliable_publication(&an_unreliable_publication_datagram()),
    )
    .await;
    let mut stopped = within_timeout(running.shutdown()).await.unwrap();
    let delivered = stopped
        .take_next_message_for_client(another_client_id())
        .unwrap();
    let pending = stopped.dispatch_next_topic_message(a_topic_id()).unwrap();

    assert_eq!(
        (
            matches!(outcome, Ok(None)),
            delivered.is_none(),
            pending.is_none()
        ),
        (true, true, true)
    );
}
