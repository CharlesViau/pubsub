use broker::Broker;
use broker::ClientId;
use broker::DispatchReport;
use broker::TopicId;
use broker::commands::Publish;
use broker::{Message, Reliability};
use broker_fixtures::client_connection::an_open_connection;
use std::sync::Arc;

pub const TOPIC_ID: TopicId = TopicId(1);
const PAYLOAD_FILL: u8 = 0xa5;

#[derive(Clone, Copy, Debug)]
pub struct DeliveryScenario {
    pub payload_bytes: usize,
    pub subscribers: usize,
    queue_capacity: usize,
}

impl Default for DeliveryScenario {
    fn default() -> Self {
        Self {
            payload_bytes: 32,
            subscribers: 1,
            queue_capacity: 1,
        }
    }
}

pub fn delivery_scenarios() -> impl Iterator<Item = DeliveryScenario> {
    [32, 1024].into_iter().flat_map(|payload_bytes| {
        [1, 64, 512].into_iter().map(move |subscribers| {
            DeliveryScenario::default()
                .with_payload_bytes(payload_bytes)
                .with_subscribers(subscribers)
        })
    })
}

impl DeliveryScenario {
    pub fn with_payload_bytes(mut self, payload_bytes: usize) -> Self {
        self.payload_bytes = payload_bytes;
        self
    }

    pub fn with_subscribers(mut self, subscribers: usize) -> Self {
        self.subscribers = subscribers;
        self
    }

    pub fn with_queue_capacity(mut self, capacity: usize) -> Self {
        self.queue_capacity = capacity;
        self
    }

    pub fn broker(self) -> Broker {
        let mut broker = Broker::default();
        broker.register_topic(TOPIC_ID, self.queue_capacity);
        for client in self.clients() {
            broker.connect(client, self.queue_capacity, an_open_connection());
            assert!(broker.subscribe(client, TOPIC_ID).unwrap());
        }
        broker
    }

    pub fn message(self) -> Message {
        Message {
            sender: None,
            wire_frame: Default::default(),
            topic_id: TOPIC_ID,
            reliability: Reliability::Reliable,
            payload: vec![PAYLOAD_FILL; self.payload_bytes],
        }
    }

    pub fn marked_message(self, marker: u8) -> Message {
        let mut message = self.message();
        *message
            .payload
            .first_mut()
            .expect("marked payload is nonempty") = marker;
        message
    }

    pub fn topic_backlog(self, messages: usize) -> (Broker, Publish) {
        let mut broker = self.with_queue_capacity(messages).broker();
        for marker in 0..messages - 1 {
            broker
                .publish(self.marked_message(u8::try_from(marker).unwrap()))
                .unwrap();
        }
        let publication = Publish {
            message: self.marked_message(u8::try_from(messages - 1).unwrap()),
        };
        (broker, publication)
    }

    pub fn assert_report(self, report: &DispatchReport) {
        self.assert_report_fields(report);
        assert!(
            report
                .message
                .payload
                .iter()
                .all(|byte| *byte == PAYLOAD_FILL)
        );
    }

    pub fn assert_marked_report(self, report: &DispatchReport, marker: u8) {
        self.assert_report_fields(report);
        let (actual_marker, payload) = report.message.payload.split_first().unwrap();
        assert_eq!(*actual_marker, marker);
        assert!(payload.iter().all(|byte| *byte == PAYLOAD_FILL));
    }

    pub fn assert_sequence(self, reports: Vec<DispatchReport>, count: usize) -> Vec<Arc<Message>> {
        assert_eq!(reports.len(), count);
        reports
            .into_iter()
            .enumerate()
            .map(|(sequence, report)| {
                self.assert_marked_report(&report, u8::try_from(sequence).unwrap());
                report.message
            })
            .collect()
    }

    fn assert_report_fields(self, report: &DispatchReport) {
        let mut recipients = report.queued_client_ids.clone();
        recipients.sort_unstable_by_key(|client| client.0);
        assert_eq!(recipients, self.clients().collect::<Vec<_>>());
        assert!(report.full_client_ids.is_empty());
        assert!(report.disconnected_client_ids.is_empty());
        assert_eq!(report.message.topic_id, TOPIC_ID);
        assert_eq!(report.message.reliability, Reliability::Reliable);
        assert_eq!(report.message.payload.len(), self.payload_bytes);
    }

    pub fn drain_deliveries(self, broker: &mut Broker, expected: &[Arc<Message>]) {
        for client in self.clients() {
            for message in expected {
                let received = broker
                    .take_next_message_for_client(client)
                    .unwrap()
                    .unwrap();
                assert!(Arc::ptr_eq(&received, message));
            }
            assert!(
                broker
                    .take_next_message_for_client(client)
                    .unwrap()
                    .is_none()
            );
        }
        assert!(
            broker
                .dispatch_next_topic_message(TOPIC_ID)
                .unwrap()
                .is_none()
        );
    }

    fn clients(self) -> impl Iterator<Item = ClientId> {
        (0..self.subscribers).map(|client| ClientId(u64::try_from(client).unwrap()))
    }
}
