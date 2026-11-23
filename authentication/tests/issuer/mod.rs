use crate::fixtures::issuer_requests::*;
use crate::fixtures::{TestIssuer, signing_keys};

#[tokio::test]
async fn a_request_line_split_across_reads_receives_the_signing_keys() {
    let issuer = TestIssuer::start().await;

    let (request_written, response) = issuer.respond_to_fragmented_request(a_key_request()).await;

    assert_eq!(
        (request_written, successful_json_response(&response)),
        (true, Some(signing_keys()))
    );
}

#[tokio::test]
async fn eof_before_the_request_line_terminator_does_not_route_the_partial_target() {
    let issuer = TestIssuer::start().await;

    let (_, response) = issuer
        .respond_to_fragmented_request(an_incomplete_key_request())
        .await;

    assert!(response.is_empty());
}

#[tokio::test]
async fn eof_before_the_header_terminator_does_not_route_the_request() {
    let issuer = TestIssuer::start().await;

    let (_, response) = issuer
        .respond_to_fragmented_request(an_incomplete_header_block())
        .await;

    assert!(response.is_empty());
}

#[tokio::test]
async fn a_request_line_exceeding_the_limit_is_closed_without_a_response() {
    let issuer = TestIssuer::start().await;

    let (_, response) = issuer
        .respond_to_fragmented_request(&an_oversized_request_line())
        .await;

    assert!(response.is_empty());
}
