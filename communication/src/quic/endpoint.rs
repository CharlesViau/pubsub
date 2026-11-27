use super::{Endpoint, VarInt};
use protocol::ENDPOINT_SHUTDOWN_CODE;

/// Closes every connection of `endpoint`, telling each peer that this end
/// shut down on purpose. The peer reads `explanation` as text.
pub fn shut_down(endpoint: &Endpoint, explanation: &[u8]) {
    endpoint.close(VarInt::from_u32(ENDPOINT_SHUTDOWN_CODE), explanation);
}
