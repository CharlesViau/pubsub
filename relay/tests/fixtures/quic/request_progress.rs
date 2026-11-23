use crate::RequestTimeouts;
use std::time::Duration;

const FIRST_REQUEST_TIMEOUT: Duration = Duration::from_millis(500);
const FRAME_COMPLETION_TIMEOUT: Duration = Duration::from_millis(100);

pub fn short_request_timeouts() -> RequestTimeouts {
    RequestTimeouts {
        first_request: FIRST_REQUEST_TIMEOUT,
        frame_completion: FRAME_COMPLETION_TIMEOUT,
    }
}
