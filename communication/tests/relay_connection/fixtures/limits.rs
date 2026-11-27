use super::a_topic_id;
use communication::quic::ConnectionLimits;
use communication::{MessageLimits, TopicId};
use std::num::NonZeroUsize;

pub(crate) const A_SMALL_DATAGRAM_BUFFER_BYTES: usize = 64;
/// As many publications as the client writes before it expects a reply.
pub(crate) const A_FULL_GROUP_OF_PUBLICATIONS: usize = 64;
const A_SMALL_MESSAGE_BYTES: usize = 64;

pub(crate) fn limits_with_a_small_datagram_buffer() -> ConnectionLimits {
    ConnectionLimits {
        datagram_receive_buffer_bytes: positive(A_SMALL_DATAGRAM_BUFFER_BYTES),
        ..ConnectionLimits::default()
    }
}

pub(crate) fn limits_with_a_receive_window_of(bytes: usize) -> ConnectionLimits {
    ConnectionLimits {
        receive_window_bytes: positive(bytes),
        ..ConnectionLimits::default()
    }
}

/// Messages small enough for [`windows_of_one_message`].
pub(crate) fn small_messages() -> MessageLimits {
    MessageLimits::new(positive(A_SMALL_MESSAGE_BYTES))
}

/// The smallest windows the transport accepts for [`small_messages`]: one
/// message fills them, so neither end can buffer a batch for the other.
pub(crate) fn windows_of_one_message() -> ConnectionLimits {
    ConnectionLimits {
        receive_window_bytes: positive(A_SMALL_MESSAGE_BYTES),
        send_window_bytes: positive(A_SMALL_MESSAGE_BYTES),
        ..ConnectionLimits::default()
    }
}

/// A batch whose requests, and whose replies, are each several times larger
/// than [`windows_of_one_message`].
pub(crate) fn a_batch_larger_than_the_windows() -> Vec<(TopicId, &'static [u8])> {
    vec![(a_topic_id(), b"tick".as_slice()); A_FULL_GROUP_OF_PUBLICATIONS]
}

fn positive(bytes: usize) -> NonZeroUsize {
    NonZeroUsize::new(bytes).expect("a fixture size is positive")
}
