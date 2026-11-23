use broker::Reliability;

pub(super) fn message_reliability(reliability: communication::Reliability) -> Reliability {
    match reliability {
        communication::Reliability::Reliable => Reliability::Reliable,
        communication::Reliability::Unreliable => Reliability::Unreliable,
    }
}

pub(super) fn delivery_reliability(reliability: Reliability) -> communication::Reliability {
    match reliability {
        Reliability::Reliable => communication::Reliability::Reliable,
        Reliability::Unreliable => communication::Reliability::Unreliable,
    }
}
