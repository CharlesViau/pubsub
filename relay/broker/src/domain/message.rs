use crate::domain::client::ClientId;
use crate::domain::topic::TopicId;
use bytes::Bytes;
use std::sync::OnceLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reliability {
    Reliable,
    Unreliable,
}

#[derive(Debug)]
pub struct Message {
    pub topic_id: TopicId,
    /// Connection that published the message; `None` when the broker itself
    /// originated it. Requests always overwrite this with the requester.
    pub sender: Option<ClientId>,
    pub reliability: Reliability,
    pub payload: Vec<u8>,
    /// The message as its host sends it on the wire, filled in the first time
    /// it is delivered so that every other recipient reuses the same bytes.
    ///
    /// SPEED OVER PURITY: a domain message should not know that it is ever
    /// encoded. Keeping the bytes here anyway lets a message fanned out to
    /// thousands of recipients be encoded once and shared with no lookup
    /// table and no lock. The clean alternative, a cache in the relay keyed
    /// by message, put one mutex on the path of every delivery to every
    /// client. The broker itself never reads this field.
    pub wire_frame: WireFrame,
}

/// A slot that the broker's host fills once with a message's encoded form.
///
/// The broker never looks inside: it only carries the bytes alongside the
/// message so that fanning a message out to many recipients costs one
/// encoding and no shared lock.
#[derive(Debug, Default)]
pub struct WireFrame(OnceLock<Bytes>);

impl WireFrame {
    pub fn get(&self) -> Option<&Bytes> {
        self.0.get()
    }

    /// Stores `frame` unless another recipient already did, and returns the
    /// bytes every recipient shares.
    pub fn get_or_store(&self, frame: Bytes) -> &Bytes {
        self.0.get_or_init(|| frame)
    }
}
