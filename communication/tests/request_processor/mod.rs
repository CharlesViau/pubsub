#[path = "../fixtures/request_processor.rs"]
mod fixtures;
mod unreliable_publication;

use super::{ProcessedRequest, process_next};
use fixtures::{
    EmptySubscriptionProtocol, INJECTED_RESPONSE, SUBSCRIBED_TOPIC, a_recording_handler,
};

#[tokio::test]
async fn the_injected_protocol_decodes_requests_and_encodes_handler_responses() {
    let handler = a_recording_handler();
    let mut output = Vec::new();

    let processed = process_next(&handler, &EmptySubscriptionProtocol, &[], &mut output)
        .await
        .unwrap();

    assert_eq!(
        (processed, handler.subscribed_topic(), output.as_slice()),
        (
            Some(ProcessedRequest {
                consumed: 0,
                publication: None
            }),
            Some(SUBSCRIBED_TOPIC),
            INJECTED_RESPONSE,
        )
    );
}
