use super::Error;
use super::control::{self, TrafficSample};
use ::relay::{QuicServer, QuicTrafficObserver};
use std::time::Instant;

#[derive(Default)]
pub(crate) enum TrafficObservation {
    #[default]
    NotStarted,
    Active {
        observer: QuicTrafficObserver,
        started: Instant,
    },
    Complete,
}

impl TrafficObservation {
    pub async fn snapshot(&mut self, server: &QuicServer) -> Result<TrafficSample, Error> {
        match self {
            Self::NotStarted => {
                let observer = server.observe_traffic().await?;
                let started = Instant::now();
                let sample = sample(&observer, started);
                *self = Self::Active { observer, started };
                Ok(sample)
            }
            Self::Active { observer, started } => {
                let sample = sample(observer, *started);
                *self = Self::Complete;
                Ok(sample)
            }
            Self::Complete => Err(control::snapshot_limit_reached().into()),
        }
    }
}

fn sample(observer: &QuicTrafficObserver, started: Instant) -> TrafficSample {
    let elapsed = started.elapsed();
    TrafficSample {
        counters: observer.snapshot(),
        elapsed,
    }
}
