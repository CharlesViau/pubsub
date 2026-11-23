use crate::fixtures::broker::take_delivery_payloads;
use crate::fixtures::broker_task::support::{complete, next_delivery};
use crate::fixtures::client::a_client_id;
use crate::fixtures::payload::{a_payload, another_payload};
use crate::fixtures::request_handler::*;
use crate::fixtures::topic::{a_topic_id, capacity_for_one_message};
use broker::Reliability;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

#[tokio::test]
async fn backlog_reports_preserve_delivery_order_and_share_the_delivered_messages() {
    let exchange = a_publication_exchange().with_pending_publication().build();
    let input = a_publish_request().build();
    let mut output = Vec::new();

    let handled = exchange.handle(&input, &mut output).await.unwrap().unwrap();
    let mut stopped = exchange.stop().await;
    let first = next_delivery(&mut stopped);
    let second = next_delivery(&mut stopped);
    let reports = handled.publication.expect("the publication was accepted");
    let payloads: Vec<_> = reports
        .iter()
        .map(|report| report.message.payload.as_slice())
        .collect();

    assert_eq!(payloads, [another_payload(), a_payload()]);
    assert!(matches!(reports.as_slice(), [first_report, second_report]
        if Arc::ptr_eq(&first_report.message, &first)
            && Arc::ptr_eq(&second_report.message, &second)));
}

#[tokio::test]
async fn a_reliable_publication_preserves_its_fields_and_is_delivered_once() {
    let exchange = a_publication_exchange().build();
    let input = a_publish_request().build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap().unwrap();
    let mut stopped = exchange.stop().await;
    let received = next_delivery(&mut stopped);
    let next = stopped.take_next_message_for_client(a_client_id()).unwrap();

    assert_eq!(
        (
            received.topic_id,
            received.reliability,
            received.payload.as_slice()
        ),
        (a_topic_id(), Reliability::Reliable, a_payload())
    );
    assert!(next.is_none());
}

#[tokio::test]
async fn an_unreliable_publication_preserves_its_reliability_and_opaque_payload() {
    let exchange = a_publication_exchange().build();
    let input = a_publish_request()
        .with_reliability(protocol::Reliability::Unreliable)
        .with_payload(an_opaque_payload())
        .build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap().unwrap();
    let mut stopped = exchange.stop().await;
    let received = next_delivery(&mut stopped);

    assert_eq!(
        (received.reliability, received.payload.as_slice()),
        (Reliability::Unreliable, an_opaque_payload())
    );
}

#[tokio::test]
async fn a_rejected_publication_preserves_the_existing_queue_and_mailbox() {
    let exchange = a_publication_exchange().with_full_topic().build();
    let input = a_publish_request()
        .with_payload(an_opaque_payload())
        .build();
    let mut output = Vec::new();

    exchange.handle(&input, &mut output).await.unwrap().unwrap();
    let mut stopped = exchange.stop().await;
    let deliveries =
        take_delivery_payloads(&mut stopped, a_client_id(), capacity_for_one_message() + 1)
            .unwrap();
    let remaining = [
        stopped.dispatch_next_topic_message(a_topic_id()).unwrap(),
        stopped.dispatch_next_topic_message(a_topic_id()).unwrap(),
    ]
    .map(|report| report.map(|report| report.message.payload.clone()));

    assert_eq!(deliveries, [Some(a_payload().to_vec()), None]);
    assert_eq!(remaining, [Some(another_payload().to_vec()), None]);
}

#[tokio::test]
async fn concatenated_requests_publish_only_the_first_frame() {
    let exchange = a_publication_exchange().build();
    let mut input = a_publish_request().build();
    let first_length = input.len();
    input.extend_from_slice(&a_publish_request().with_payload(another_payload()).build());
    let mut output = Vec::new();

    let handled = exchange.handle(&input, &mut output).await.unwrap().unwrap();
    let mut stopped = exchange.stop().await;
    let deliveries =
        take_delivery_payloads(&mut stopped, a_client_id(), capacity_for_one_message() + 1)
            .unwrap();

    assert_eq!(handled.consumed, first_length);
    assert_eq!(deliveries, [Some(a_payload().to_vec()), None]);
}

#[tokio::test]
async fn cancelling_an_admitted_request_keeps_the_publication_after_input_is_dropped() {
    let (handler, task) = a_paused_publication_exchange();
    let input = a_publish_request()
        .with_payload(an_opaque_payload())
        .build();
    let mut output = a_response_buffer();

    let was_pending = {
        let mut request = pin!(handle_publication(&handler, &input, &mut output));
        poll_fn(|context| Poll::Ready(request.as_mut().poll(context).is_pending())).await
    };
    drop(input);
    drop(handler);
    let mut stopped = complete(tokio::spawn(task.run())).await;
    let received = next_delivery(&mut stopped);

    assert!(was_pending);
    assert_eq!(received.payload, an_opaque_payload());
    assert_eq!(output, a_response_buffer());
}
