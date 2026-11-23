use broker::Broker;
use broker::ClientId;
use broker::TopicId;
use broker::{Message, Reliability};
use broker_fixtures::client_connection::an_open_connection;

const CLIENT_ID: ClientId = ClientId(0);
const QUEUE_CAPACITY: usize = 1;

#[derive(Clone, Copy)]
pub struct DisconnectScenario {
    pub topics: usize,
    pub subscribed_topics: usize,
}

impl Default for DisconnectScenario {
    fn default() -> Self {
        Self {
            topics: 100,
            subscribed_topics: 4,
        }
    }
}

pub fn disconnect_scenarios() -> impl Iterator<Item = DisconnectScenario> {
    [100, 10_000].into_iter().map(|topics| DisconnectScenario {
        topics,
        ..DisconnectScenario::default()
    })
}

impl DisconnectScenario {
    pub fn broker(self) -> Broker {
        let mut broker = Broker::default();
        broker.connect(CLIENT_ID, QUEUE_CAPACITY, an_open_connection());
        for topic in self.topic_ids(self.topics) {
            broker.register_topic(topic, QUEUE_CAPACITY);
        }
        for topic in self.topic_ids(self.subscribed_topics) {
            assert!(broker.subscribe(CLIENT_ID, topic).unwrap());
        }
        broker
    }

    pub fn disconnect(self, broker: &mut Broker) {
        broker.disconnect(CLIENT_ID);
    }

    pub fn assert_disconnected(self, mut broker: Broker) {
        assert!(broker.take_next_message_for_client(CLIENT_ID).is_err());
        broker.connect(CLIENT_ID, QUEUE_CAPACITY, an_open_connection());
        for topic in self.topic_ids(self.subscribed_topics) {
            assert_no_subscribers(&mut broker, topic);
        }
        assert!(
            broker
                .take_next_message_for_client(CLIENT_ID)
                .unwrap()
                .is_none()
        );
    }

    fn topic_ids(self, count: usize) -> impl Iterator<Item = TopicId> {
        (0..count).map(|topic| TopicId(u32::try_from(topic).unwrap()))
    }
}

fn assert_no_subscribers(broker: &mut Broker, topic_id: TopicId) {
    broker
        .publish(Message {
            sender: None,
            wire_frame: Default::default(),
            topic_id,
            reliability: Reliability::Reliable,
            payload: Vec::new(),
        })
        .unwrap();
    let report = broker
        .dispatch_next_topic_message(topic_id)
        .unwrap()
        .unwrap();
    assert!(report.queued_client_ids.is_empty());
    assert!(report.full_client_ids.is_empty());
    assert!(report.disconnected_client_ids.is_empty());
}
