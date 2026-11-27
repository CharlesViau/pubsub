use std::fmt::Display;
use std::future::Future;
use tokio::time::{Instant, sleep_until};

#[derive(Default)]
pub struct ReceiveFailures {
    count: usize,
    first_failure: Option<String>,
}

impl ReceiveFailures {
    pub fn record<E: Display>(&mut self, traffic: &str, result: Result<(), E>) {
        if let Err(error) = result {
            self.count += 1;
            self.first_failure
                .get_or_insert_with(|| format!("{traffic}: {error}"));
        }
    }

    pub fn count(&self) -> usize {
        self.count
    }

    pub fn problem(&self) -> Option<String> {
        let reason = self.first_failure.as_deref()?;
        let plural = if self.count == 1 { "" } else { "s" };
        Some(format!(
            "{} receiver{plural} failed before the drain deadline, the first with: {reason}",
            self.count
        ))
    }
}

pub async fn receive_before<T, E>(
    deadline: Instant,
    receive: impl Future<Output = Result<T, E>>,
) -> Result<Option<T>, E> {
    if Instant::now() >= deadline {
        return Ok(None);
    }
    tokio::select! {
        biased;
        _ = sleep_until(deadline) => Ok(None),
        result = receive => {
            if Instant::now() >= deadline { Ok(None) } else { result.map(Some) }
        }
    }
}
