use communication::Reliability;

const PERCENTAGE_SCALE: u64 = 100;

#[derive(Clone, Copy, Default)]
pub struct TrafficProfile {
    unreliable_percent: u8,
}

impl TrafficProfile {
    pub fn new(unreliable_percent: u8) -> Self {
        assert!(unreliable_percent <= 100);
        Self { unreliable_percent }
    }

    pub fn reliability(self, sequence: u64) -> Reliability {
        let position = sequence % PERCENTAGE_SCALE;
        let percent = u64::from(self.unreliable_percent);
        if (position + 1) * percent / PERCENTAGE_SCALE > position * percent / PERCENTAGE_SCALE {
            Reliability::Unreliable
        } else {
            Reliability::Reliable
        }
    }

    pub fn unreliable_before(self, sequence: u64) -> u64 {
        let percent = u64::from(self.unreliable_percent);
        sequence / PERCENTAGE_SCALE * percent
            + sequence % PERCENTAGE_SCALE * percent / PERCENTAGE_SCALE
    }

    pub fn has_unreliable(self) -> bool {
        self.unreliable_percent != 0
    }
}
