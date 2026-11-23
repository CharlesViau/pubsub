use super::a_topic_id;
use protocol::{Delivery, Reliability};

pub fn a_delivery() -> DeliveryBuilder<'static> {
    DeliveryBuilder {
        reliability: Reliability::Reliable,
        payload: b"first",
    }
}

pub struct DeliveryBuilder<'a> {
    reliability: Reliability,
    payload: &'a [u8],
}

impl<'a> DeliveryBuilder<'a> {
    pub fn with_reliability(mut self, reliability: Reliability) -> Self {
        self.reliability = reliability;
        self
    }

    pub fn with_payload<'b>(self, payload: &'b [u8]) -> DeliveryBuilder<'b> {
        DeliveryBuilder {
            reliability: self.reliability,
            payload,
        }
    }

    pub fn build(self) -> Delivery<'a> {
        Delivery {
            topic_id: a_topic_id(),
            sender: protocol::ClientId::RELAY,
            reliability: self.reliability,
            payload: self.payload,
        }
    }
}
