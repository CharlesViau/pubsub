use super::{DeliveryScenario, TOPIC_ID};
use broker::Broker;
use broker::application::broker_task::BrokerCommand;
use broker::domain::message::Message;
use broker::infrastructure::tokio_broker::{BrokerHandle, RunningBroker};
use std::num::NonZeroUsize;
use std::sync::{Arc, mpsc};
use tokio::sync::oneshot;

pub struct RunningBrokerFixture {
    pub scenario: DeliveryScenario,
    running: RunningBroker,
}

impl RunningBrokerFixture {
    pub fn start(scenario: DeliveryScenario, capacity: usize) -> Self {
        let broker = scenario.with_queue_capacity(capacity).broker();
        let capacity = NonZeroUsize::new(capacity).expect("fixture capacity is positive");
        Self {
            scenario,
            running: RunningBroker::start(broker, capacity),
        }
    }

    pub fn handle(&self) -> &BrokerHandle {
        self.running.handle()
    }

    pub async fn drain(&self, messages: Vec<Arc<Message>>) {
        let command = DrainDeliveries {
            scenario: self.scenario,
            messages,
        };
        self.handle().try_send(command).unwrap().await.unwrap();
    }

    pub async fn stop(self) {
        let mut stopped = self.running.shutdown().await.unwrap();
        assert!(
            stopped
                .dispatch_next_topic_message(TOPIC_ID)
                .unwrap()
                .is_none()
        );
    }
}

#[derive(Debug)]
struct DrainDeliveries {
    scenario: DeliveryScenario,
    messages: Vec<Arc<Message>>,
}

impl BrokerCommand for DrainDeliveries {
    type Output = ();

    fn execute(self, broker: &mut Broker) {
        self.scenario.drain_deliveries(broker, &self.messages);
    }
}

pub async fn pause(handle: &BrokerHandle) -> mpsc::Sender<()> {
    let (started, observed) = oneshot::channel();
    let (release, gate) = mpsc::channel();
    let _reply = handle
        .try_send(AdmissionGate {
            started,
            release: gate,
        })
        .unwrap();
    observed.await.unwrap();
    release
}

#[derive(Debug)]
struct AdmissionGate {
    started: oneshot::Sender<()>,
    release: mpsc::Receiver<()>,
}

impl BrokerCommand for AdmissionGate {
    type Output = ();

    fn execute(self, _: &mut Broker) {
        self.started.send(()).unwrap();
        self.release.recv().unwrap();
    }
}
