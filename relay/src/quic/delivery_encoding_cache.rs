use crate::request_handler::DeliveryEncoder;
use broker::Message;
use bytes::Bytes;
use communication::{MessageEncodeError, MessageLimits};
use std::collections::{HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, Weak};

pub(super) struct DeliveryEncodingCache {
    cache: Mutex<DeliveryCacheState>,
}

impl DeliveryEncodingCache {
    pub(super) fn new(limits: MessageLimits, capacity: NonZeroUsize) -> Self {
        Self {
            cache: Mutex::new(DeliveryCacheState {
                encoder: DeliveryEncoder::new(limits),
                capacity: capacity.get(),
                entries: HashMap::new(),
                insertion_order: VecDeque::new(),
            }),
        }
    }

    pub(super) fn encode(&self, message: &Arc<Message>) -> Result<Bytes, MessageEncodeError> {
        self.cache
            .lock()
            .expect("encoded deliveries remain accessible")
            .encode_or_reuse(message)
    }
}

struct DeliveryCacheState {
    encoder: DeliveryEncoder,
    capacity: usize,
    entries: HashMap<usize, CachedDelivery>,
    insertion_order: VecDeque<usize>,
}

impl DeliveryCacheState {
    fn encode_or_reuse(&mut self, message: &Arc<Message>) -> Result<Bytes, MessageEncodeError> {
        if let Some(frame_bytes) = self.find_encoded(message) {
            return Ok(frame_bytes);
        }
        let mut frame_bytes = Vec::new();
        self.encoder.encode_into(message, &mut frame_bytes)?;
        let frame_bytes = Bytes::from(frame_bytes);
        self.remember(message, frame_bytes.clone());
        Ok(frame_bytes)
    }

    fn find_encoded(&self, message: &Arc<Message>) -> Option<Bytes> {
        let cached = self.entries.get(&(Arc::as_ptr(message) as usize))?;
        cached.encoded_for(message)
    }

    fn remember(&mut self, message: &Arc<Message>, frame_bytes: Bytes) {
        let message_address = Arc::as_ptr(message) as usize;
        if self.entries.remove(&message_address).is_some() {
            self.insertion_order
                .retain(|cached_address| *cached_address != message_address);
        }
        self.evict_if_full();
        self.insertion_order.push_back(message_address);
        self.entries.insert(
            message_address,
            CachedDelivery {
                source_message: Arc::downgrade(message),
                frame_bytes,
            },
        );
    }

    fn evict_if_full(&mut self) {
        if self.entries.len() == self.capacity {
            let oldest_address = self
                .insertion_order
                .pop_front()
                .expect("a full cache has an oldest entry");
            self.entries.remove(&oldest_address);
        }
    }
}

struct CachedDelivery {
    source_message: Weak<Message>,
    frame_bytes: Bytes,
}

impl CachedDelivery {
    fn encoded_for(&self, message: &Arc<Message>) -> Option<Bytes> {
        let cached_message = self.source_message.upgrade()?;
        Arc::ptr_eq(&cached_message, message).then(|| self.frame_bytes.clone())
    }
}
