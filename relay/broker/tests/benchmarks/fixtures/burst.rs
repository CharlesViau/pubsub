use super::DeliveryScenario;
use super::running_broker::{RunningBrokerFixture, pause_command_processing};
use broker::Message;
use broker::PublishResult;
use broker::commands::Publish;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::oneshot;

struct MarkedPublication {
    marker: u8,
    command: Publish,
}

struct PendingPublication {
    admitted_at: Instant,
    reply: oneshot::Receiver<PublishResult>,
    expected_marker: u8,
}

struct CompletedPublication {
    elapsed: Duration,
    result: Result<PublishResult, oneshot::error::RecvError>,
    expected_marker: u8,
}

pub struct PendingBurst {
    publications: Vec<MarkedPublication>,
    pending: Vec<PendingPublication>,
    completed: Vec<CompletedPublication>,
    release: mpsc::Sender<()>,
}

pub struct BurstResult {
    pub latencies: Vec<Duration>,
    pub messages: Vec<Arc<Message>>,
}

impl PendingBurst {
    pub async fn admit(fixture: &RunningBrokerFixture, publication_count: usize) -> Self {
        let publications = marked_publications(fixture.scenario, publication_count);
        let pending = Vec::with_capacity(publication_count);
        let completed = Vec::with_capacity(publication_count);
        let release = pause_command_processing(fixture.handle()).await;
        let mut burst = Self {
            publications,
            pending,
            completed,
            release,
        };
        burst.admit_publications(fixture);
        burst
    }

    fn admit_publications(&mut self, fixture: &RunningBrokerFixture) {
        for publication in self.publications.drain(..) {
            let admitted_at = Instant::now();
            let reply = fixture.handle().try_send(publication.command).unwrap();
            self.pending.push(PendingPublication {
                admitted_at,
                reply,
                expected_marker: publication.marker,
            });
        }
    }

    pub fn assert_queue_full(&self, fixture: &RunningBrokerFixture) {
        let rejected = fixture.handle().try_send(Publish {
            message: fixture.scenario.message(),
        });
        assert!(matches!(rejected, Err(TrySendError::Full(_))));
    }

    pub async fn release_and_collect_replies(mut self, scenario: DeliveryScenario) -> BurstResult {
        self.release.send(()).unwrap();
        for pending in self.pending.drain(..) {
            let result = pending.reply.await;
            self.completed.push(CompletedPublication {
                elapsed: pending.admitted_at.elapsed(),
                result,
                expected_marker: pending.expected_marker,
            });
        }
        validate_completed(scenario, self.completed)
    }
}

fn marked_publications(
    scenario: DeliveryScenario,
    publication_count: usize,
) -> Vec<MarkedPublication> {
    (0..publication_count)
        .map(|sequence| {
            let marker = u8::try_from(sequence).unwrap();
            MarkedPublication {
                marker,
                command: Publish {
                    message: scenario.marked_message(marker),
                },
            }
        })
        .collect()
}

fn validate_completed(
    scenario: DeliveryScenario,
    completed: Vec<CompletedPublication>,
) -> BurstResult {
    let mut latencies = Vec::with_capacity(completed.len());
    let mut messages = Vec::with_capacity(completed.len());
    for publication in completed {
        let mut reports = publication.result.unwrap().unwrap();
        assert_eq!(reports.len(), 1);
        let report = reports.pop().unwrap();
        scenario.assert_marked_report(&report, publication.expected_marker);
        latencies.push(publication.elapsed);
        messages.push(report.message);
    }
    BurstResult {
        latencies,
        messages,
    }
}
