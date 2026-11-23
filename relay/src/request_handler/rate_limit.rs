use std::num::NonZeroU32;
use std::sync::Mutex;
use tokio::time::Instant;

/// Token-bucket limit on the publications one connection may submit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishRateLimit {
    /// Publications allowed per second once the burst is spent.
    pub per_second: NonZeroU32,
    /// Publications allowed at once after a quiet period.
    pub burst: NonZeroU32,
}

pub(super) struct PublishBudget {
    limit: PublishRateLimit,
    state: Mutex<BudgetState>,
}

struct BudgetState {
    available: f64,
    refilled_at: Instant,
}

impl PublishBudget {
    pub(super) fn new(limit: PublishRateLimit) -> Self {
        Self {
            limit,
            state: Mutex::new(BudgetState {
                available: f64::from(limit.burst.get()),
                refilled_at: Instant::now(),
            }),
        }
    }

    /// Spends one publication from the budget, or reports that none is left.
    pub(super) fn try_spend(&self) -> bool {
        let mut state = self
            .state
            .lock()
            .expect("the publish budget remains usable");
        let now = Instant::now();
        let earned = now.duration_since(state.refilled_at).as_secs_f64()
            * f64::from(self.limit.per_second.get());
        state.available = (state.available + earned).min(f64::from(self.limit.burst.get()));
        state.refilled_at = now;
        if state.available < 1.0 {
            return false;
        }
        state.available -= 1.0;
        true
    }
}
