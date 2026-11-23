use super::{a_topic_id, within_timeout};
use communication::{ReceiveError, RelayConnection, RequestError};

pub const PUBLISHER_IDS: [u8; 2] = [1, 2];
pub const MESSAGES_PER_PUBLISHER: usize = 4;
pub const TOTAL_PUBLICATIONS: usize = PUBLISHER_IDS.len() * MESSAGES_PER_PUBLISHER;

pub async fn publish_sequence(
    client: &mut RelayConnection,
    publisher_id: u8,
) -> Result<(), RequestError> {
    for payload in expected_publications(&[publisher_id]) {
        client.publish(a_topic_id(), &payload).await?;
    }
    Ok(())
}

pub async fn receive_publications(
    client: &mut RelayConnection,
    count: usize,
) -> Result<Vec<Vec<u8>>, ReceiveError> {
    let mut received = Vec::with_capacity(count);
    for _ in 0..count {
        received.push(client.receive().await?.payload.to_vec());
    }
    Ok(received)
}

pub fn expected_publications(publisher_ids: &[u8]) -> Vec<Vec<u8>> {
    publisher_ids
        .iter()
        .flat_map(|publisher_id| {
            (0..MESSAGES_PER_PUBLISHER).map(move |sequence| {
                vec![
                    *publisher_id,
                    u8::try_from(sequence).expect("the fixture sequence fits one byte"),
                ]
            })
        })
        .collect()
}

pub async fn close_clients(clients: impl IntoIterator<Item = RelayConnection>) {
    for client in clients {
        within_timeout(client.close()).await.unwrap();
    }
}
