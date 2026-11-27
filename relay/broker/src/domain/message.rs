use crate::domain::client::ClientId;
use crate::domain::topic::TopicId;
use bytes::Bytes;
use std::any::TypeId;
use std::sync::OnceLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reliability {
    Reliable,
    Unreliable,
}

/// Supplies a host's wire encoding without making the broker depend on it.
///
/// Instances of the same concrete type must produce interchangeable bytes:
/// the cache identifies their format by `TypeId`. Use distinct types for
/// distinct wire formats. Per-instance restrictions, such as a frame-size
/// limit, must be enforced by both encoding and cached-frame validation.
pub trait MessageEncoder {
    type Error;

    /// Produces bytes valid for this encoder instance without consulting the cache.
    fn encode(&self, message: &Message) -> Result<Bytes, Self::Error>;

    /// Checks this instance's restrictions before bytes from another instance
    /// of the same encoder type are reused.
    fn validate_frame(&self, frame: &[u8]) -> Result<(), Self::Error>;
}

/// A routed message whose content can change only through cache-invalidating
/// setters. The broker owns routing and sender attribution; its host owns
/// the meaning of the encoded bytes.
#[derive(Debug)]
pub struct Message {
    topic_id: TopicId,
    /// Connection that published the message; `None` when the broker itself
    /// originated it. Requests always overwrite this with the requester.
    sender: Option<ClientId>,
    reliability: Reliability,
    payload: Vec<u8>,
    /// The host's encoded message, filled during admission or first delivery
    /// and shared until a setter changes the content.
    ///
    /// SPEED OVER PURITY: a domain message should not need its wire encoding.
    /// Keeping a small slot and encoder tag here lets fanout share the bytes
    /// without a payload hash or a lookup for each recipient. The former
    /// relay cache required a shared mutex lookup on every delivery. This
    /// per-message cost removes that contention, and the bytes are freed with
    /// the message. The broker never interprets them; content changes discard
    /// them so the host cannot reuse an obsolete sender, topic or payload.
    wire_frame: OnceLock<EncodedFrame>,
}

impl Message {
    pub fn new(topic_id: TopicId, reliability: Reliability, payload: Vec<u8>) -> Self {
        Self {
            topic_id,
            sender: None,
            reliability,
            payload,
            wire_frame: OnceLock::new(),
        }
    }

    pub fn with_sender(mut self, sender: ClientId) -> Self {
        self.set_sender(Some(sender));
        self
    }

    pub fn topic_id(&self) -> TopicId {
        self.topic_id
    }

    pub fn sender(&self) -> Option<ClientId> {
        self.sender
    }

    pub fn reliability(&self) -> Reliability {
        self.reliability
    }

    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    pub fn set_topic_id(&mut self, topic_id: TopicId) {
        if self.topic_id != topic_id {
            self.topic_id = topic_id;
            self.wire_frame.take();
        }
    }

    pub fn set_sender(&mut self, sender: Option<ClientId>) {
        if self.sender != sender {
            self.sender = sender;
            self.wire_frame.take();
        }
    }

    pub fn set_reliability(&mut self, reliability: Reliability) {
        if self.reliability != reliability {
            self.reliability = reliability;
            self.wire_frame.take();
        }
    }

    pub fn set_payload(&mut self, payload: Vec<u8>) {
        self.payload = payload;
        self.wire_frame.take();
    }

    /// Reuses this encoder type's cached bytes after per-instance validation.
    /// Concurrent encodings of the same type share the winning allocation.
    /// If another encoder type already owns the slot, this encoding is returned
    /// without replacing or reusing that other format.
    pub fn encoded_with<E: MessageEncoder + 'static>(
        &self,
        encoder: &E,
    ) -> Result<Bytes, E::Error> {
        if let Some(frame) = self.cached_frame::<E>() {
            encoder.validate_frame(frame)?;
            return Ok(frame.clone());
        }
        let frame = EncodedFrame {
            encoder: TypeId::of::<E>(),
            bytes: encoder.encode(self)?,
        };
        match self.wire_frame.set(frame) {
            Ok(()) => Ok(self.wire_frame.get().unwrap().bytes.clone()),
            Err(frame) => match self.cached_frame::<E>() {
                Some(cached) => {
                    encoder.validate_frame(cached)?;
                    Ok(cached.clone())
                }
                None => Ok(frame.bytes),
            },
        }
    }

    fn cached_frame<E: 'static>(&self) -> Option<&Bytes> {
        self.wire_frame
            .get()
            .filter(|frame| frame.encoder == TypeId::of::<E>())
            .map(|frame| &frame.bytes)
    }
}

#[derive(Debug)]
struct EncodedFrame {
    encoder: TypeId,
    bytes: Bytes,
}
