use super::fixtures::{
    a_recording_handler, an_unreliable_publication, an_unreliable_publication_datagram,
    invalid_publication_datagrams, publication_rejections,
};
use crate::{MessageLimits, RequestProcessingError, RequestProcessor};

#[tokio::test]
async fn an_unreliable_publication_uses_the_publication_handler_without_a_response() {
    let handler = a_recording_handler();
    let processor = RequestProcessor::new(handler.clone(), MessageLimits::default());

    let result = processor
        .handle_unreliable_publication(&an_unreliable_publication_datagram())
        .await;

    assert_eq!(
        (result, handler.publications()),
        (Ok(Some(())), vec![an_unreliable_publication()])
    );
}

#[tokio::test]
async fn rejected_unreliable_publications_produce_no_output_or_response() {
    for rejection in publication_rejections() {
        let handler = a_recording_handler().with_publication_rejection(rejection);
        let processor = RequestProcessor::new(handler.clone(), MessageLimits::default());

        let result = processor
            .handle_unreliable_publication(&an_unreliable_publication_datagram())
            .await;

        assert_eq!(
            (result, handler.publications()),
            (Ok(None), vec![an_unreliable_publication()]),
            "{rejection:?}"
        );
    }
}

#[tokio::test]
async fn malformed_unreliable_publications_never_reach_the_handler() {
    for (case, bytes, expected) in invalid_publication_datagrams() {
        let handler = a_recording_handler();
        let processor = RequestProcessor::new(handler.clone(), MessageLimits::default());

        let result = processor.handle_unreliable_publication(&bytes).await;

        assert_eq!(
            (result, handler.publications()),
            (Err(expected), vec![]),
            "{case}"
        );
    }
}

#[tokio::test]
async fn unreliable_publication_handler_failures_are_preserved() {
    let expected = RequestProcessingError::UnexpectedRequest;
    let handler = a_recording_handler().with_publication_failure(expected.clone());
    let processor = RequestProcessor::new(handler.clone(), MessageLimits::default());

    let result = processor
        .handle_unreliable_publication(&an_unreliable_publication_datagram())
        .await;

    assert_eq!(
        (result, handler.publications()),
        (Err(expected), vec![an_unreliable_publication()])
    );
}
