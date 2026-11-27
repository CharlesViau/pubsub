use communication::quic::ConnectionLimits;
use std::num::NonZeroUsize;

pub(crate) const A_SMALL_DATAGRAM_BUFFER_BYTES: usize = 64;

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

fn positive(bytes: usize) -> NonZeroUsize {
    NonZeroUsize::new(bytes).expect("a fixture size is positive")
}
