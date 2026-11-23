use crate::measurement::LatencyHistogram;
use crate::workload::ChurnResult;

#[derive(Default)]
pub(super) struct ChurnCounts {
    pub started: u64,
    pub completed: u64,
    pub stopped_at_end: u64,
    pub received: u64,
    pub failed_workers: usize,
    pub latency: LatencyHistogram,
}

impl ChurnCounts {
    pub fn new(workers: &[ChurnResult]) -> Self {
        let mut counts = Self::default();
        for worker in workers {
            counts.started += worker.started;
            counts.completed += worker.completed;
            counts.stopped_at_end += worker.stopped_at_end;
            counts.received += worker.received;
            counts.failed_workers += usize::from(failure_reason(worker).is_some());
            counts.latency.merge(&worker.latency);
        }
        counts
    }
}

pub(super) fn failure_reason(worker: &ChurnResult) -> Option<&str> {
    if let Some(reason) = &worker.failure {
        return Some(reason);
    }
    if worker.completed == 0 {
        return Some("no complete connect/subscribe/receive/unsubscribe/close cycle");
    }
    if worker.stopped_at_end > 1
        || worker.completed.checked_add(worker.stopped_at_end) != Some(worker.started)
    {
        return Some("started cycles do not match completed cycles and the declared end cutoff");
    }
    if worker.received != worker.completed {
        return Some("verified deliveries do not match completed cycles");
    }
    None
}
