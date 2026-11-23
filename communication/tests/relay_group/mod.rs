mod interest;

use super::join::{Exchange, join_all};
use super::{ClientAddress, GroupDelivery, RelayId};
use crate::{ClientId, Delivery, Reliability, TopicId};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Barrier, oneshot};

const A_RELAY: RelayId = RelayId(3);
const A_CLIENT: ClientId = ClientId(42);
const A_TOPIC: TopicId = TopicId(7);
const A_PAYLOAD: &[u8] = b"payload";
const PATIENCE: Duration = Duration::from_secs(5);

fn a_delivery_sent_by(sender: ClientId) -> GroupDelivery {
    let delivery = Delivery::new(A_TOPIC, A_PAYLOAD)
        .sent_by(sender)
        .with_reliability(Reliability::Unreliable);
    GroupDelivery::arriving_from(A_RELAY, delivery)
}

#[test]
fn a_group_delivery_keeps_what_the_relay_sent_and_adds_the_relay() {
    let delivery = a_delivery_sent_by(A_CLIENT);

    assert_eq!(
        delivery,
        GroupDelivery {
            relay: A_RELAY,
            topic_id: A_TOPIC,
            sender: A_CLIENT,
            reliability: Reliability::Unreliable,
            payload: A_PAYLOAD.to_vec(),
        }
    );
}

#[test]
fn a_delivery_published_by_a_client_names_that_client_on_its_relay() {
    let address = a_delivery_sent_by(A_CLIENT).sender_address();

    assert_eq!(
        address,
        Some(ClientAddress {
            relay: A_RELAY,
            client: A_CLIENT,
        })
    );
}

#[test]
fn a_delivery_from_the_relay_itself_has_no_sender_address() {
    let address = a_delivery_sent_by(ClientId::RELAY).sender_address();

    assert_eq!(address, None);
}

#[tokio::test]
async fn outcomes_keep_the_order_of_the_exchanges_whatever_order_they_finish_in() {
    let (finish_first, first) = oneshot::channel();
    let (finish_second, second) = oneshot::channel();
    let exchanges: Vec<Exchange<'_, &str>> = vec![
        Box::pin(async { first.await.unwrap() }),
        Box::pin(async { second.await.unwrap() }),
    ];
    let finishing_in_reverse = async {
        finish_second.send("second").unwrap();
        tokio::task::yield_now().await;
        finish_first.send("first").unwrap();
    };

    let (outcomes, ()) = tokio::join!(join_all(exchanges), finishing_in_reverse);

    assert_eq!(outcomes, ["first", "second"]);
}

#[tokio::test]
async fn every_exchange_is_under_way_before_any_of_them_has_to_finish() {
    let meeting = Arc::new(Barrier::new(2));
    let exchanges: Vec<Exchange<'_, bool>> = (0..2)
        .map(|_| {
            let meeting = meeting.clone();
            Box::pin(async move { meeting.wait().await.is_leader() }) as Exchange<'_, bool>
        })
        .collect();

    let outcomes = tokio::time::timeout(PATIENCE, join_all(exchanges))
        .await
        .expect("exchanges run one after the other would wait for each other forever");

    assert_eq!(outcomes.iter().filter(|&&leader| leader).count(), 1);
}

#[tokio::test]
async fn no_exchanges_give_no_outcomes() {
    let outcomes = join_all(Vec::<Exchange<'_, ()>>::new()).await;

    assert!(outcomes.is_empty());
}
