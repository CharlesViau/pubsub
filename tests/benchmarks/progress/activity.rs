use super::Snapshot;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, Default)]
pub struct Activity {
    counters: Option<Arc<Counters>>,
}

#[derive(Default)]
struct Counters {
    publications: AtomicU64,
    unreliable_submissions: AtomicU64,
    deliveries: AtomicU64,
    cycles: AtomicU64,
    failures: AtomicU64,
    resynchronized: AtomicU64,
}

impl Activity {
    pub(super) fn enabled() -> Self {
        Self {
            counters: Some(Arc::default()),
        }
    }

    pub fn published(&self) {
        if let Some(counters) = &self.counters {
            counters.publications.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn received(&self) {
        if let Some(counters) = &self.counters {
            counters.deliveries.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn submitted_unreliably(&self) {
        if let Some(counters) = &self.counters {
            counters
                .unreliable_submissions
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn cycle_completed(&self) {
        if let Some(counters) = &self.counters {
            counters.cycles.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn failed(&self) {
        if let Some(counters) = &self.counters {
            counters.failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn resynchronized(&self) {
        if let Some(counters) = &self.counters {
            counters.resynchronized.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn snapshot(&self) -> Snapshot {
        let Some(counters) = &self.counters else {
            return Snapshot::default();
        };
        Snapshot {
            publications: counters.publications.load(Ordering::Relaxed),
            unreliable_submissions: counters.unreliable_submissions.load(Ordering::Relaxed),
            deliveries: counters.deliveries.load(Ordering::Relaxed),
            cycles: counters.cycles.load(Ordering::Relaxed),
            failures: counters.failures.load(Ordering::Relaxed),
            resynchronized: counters.resynchronized.load(Ordering::Relaxed),
        }
    }
}
