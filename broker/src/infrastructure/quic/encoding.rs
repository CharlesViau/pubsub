use crate::domain::message::Message;
use crate::infrastructure::protocol_handler::DeliveryEncoder;
use bytes::Bytes;
use protocol::{EncodeError, FrameCodec};
use std::collections::{HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, Weak};

pub(super) struct EncodedDeliveries {
    cache: Mutex<DeliveryCache>,
}

impl EncodedDeliveries {
    pub(super) fn new(codec: FrameCodec, capacity: NonZeroUsize) -> Self {
        Self {
            cache: Mutex::new(DeliveryCache {
                encoder: DeliveryEncoder::new(codec),
                capacity: capacity.get(),
                entries: HashMap::new(),
                insertion_order: VecDeque::new(),
            }),
        }
    }

    pub(super) fn encode(&self, message: &Arc<Message>) -> Result<Bytes, EncodeError> {
        self.cache
            .lock()
            .expect("encoded deliveries remain accessible")
            .encode_or_reuse(message)
    }
}

struct DeliveryCache {
    encoder: DeliveryEncoder,
    capacity: usize,
    entries: HashMap<usize, CachedDelivery>,
    insertion_order: VecDeque<usize>,
}

impl DeliveryCache {
    fn encode_or_reuse(&mut self, message: &Arc<Message>) -> Result<Bytes, EncodeError> {
        if let Some(encoded) = self.find_encoded(message) {
            return Ok(encoded);
        }
        let mut encoded = Vec::new();
        self.encoder.encode_into(message, &mut encoded)?;
        let encoded = Bytes::from(encoded);
        self.remember(message, encoded.clone());
        Ok(encoded)
    }

    fn find_encoded(&self, message: &Arc<Message>) -> Option<Bytes> {
        let cached = self.entries.get(&(Arc::as_ptr(message) as usize))?;
        cached.encoded_for(message)
    }

    fn remember(&mut self, message: &Arc<Message>, encoded: Bytes) {
        let key = Arc::as_ptr(message) as usize;
        if self.entries.remove(&key).is_some() {
            self.insertion_order.retain(|cached_key| *cached_key != key);
        }
        self.evict_if_full();
        self.insertion_order.push_back(key);
        self.entries.insert(
            key,
            CachedDelivery {
                message: Arc::downgrade(message),
                encoded,
            },
        );
    }

    fn evict_if_full(&mut self) {
        if self.entries.len() == self.capacity {
            let oldest = self
                .insertion_order
                .pop_front()
                .expect("a full cache has an oldest entry");
            self.entries.remove(&oldest);
        }
    }
}

struct CachedDelivery {
    message: Weak<Message>,
    encoded: Bytes,
}

impl CachedDelivery {
    fn encoded_for(&self, message: &Arc<Message>) -> Option<Bytes> {
        let original = self.message.upgrade()?;
        Arc::ptr_eq(&original, message).then(|| self.encoded.clone())
    }
}
