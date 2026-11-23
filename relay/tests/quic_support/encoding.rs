use super::super::delivery_encoding_cache::DeliveryEncodingCache;
use super::fixtures::*;
use communication::MessageLimits;
use protocol::{FrameCodec, Packet};
use std::sync::{Arc, Barrier};

#[test]
fn recipients_of_the_same_message_share_encoded_bytes() {
    let cache = DeliveryEncodingCache::new(MessageLimits::default(), capacity_for_two());
    let message = Arc::new(a_message());

    let first = cache.encode(&message).unwrap();
    let second = cache.encode(&Arc::clone(&message)).unwrap();

    assert_eq!(first.as_ptr(), second.as_ptr());
}

#[test]
fn different_message_allocations_have_separate_cache_entries() {
    let cache = DeliveryEncodingCache::new(MessageLimits::default(), capacity_for_two());
    let first_message = Arc::new(a_message());
    let second_message = Arc::new(a_message());

    let first = cache.encode(&first_message).unwrap();
    let second = cache.encode(&second_message).unwrap();

    assert_ne!(first.as_ptr(), second.as_ptr());
}

#[test]
fn the_cache_evicts_the_oldest_message_at_capacity() {
    let cache = DeliveryEncodingCache::new(MessageLimits::default(), capacity_for_one());
    let first_message = Arc::new(a_message());
    let second_message = Arc::new(another_message());

    let original = cache.encode(&first_message).unwrap();
    let _second = cache.encode(&second_message).unwrap();
    let encoded_again = cache.encode(&first_message).unwrap();

    assert_ne!(original.as_ptr(), encoded_again.as_ptr());
    assert_eq!(original, encoded_again);
}

#[test]
fn reading_an_entry_does_not_change_fifo_eviction_order() {
    let cache = DeliveryEncodingCache::new(MessageLimits::default(), capacity_for_two());
    let first_message = Arc::new(a_message());
    let second_message = Arc::new(another_message());
    let third_message = Arc::new(a_message());

    let first = cache.encode(&first_message).unwrap();
    let second = cache.encode(&second_message).unwrap();
    let _revisited = cache.encode(&first_message).unwrap();
    let _third = cache.encode(&third_message).unwrap();
    let remaining = cache.encode(&second_message).unwrap();
    let encoded_again = cache.encode(&first_message).unwrap();

    assert_eq!(second.as_ptr(), remaining.as_ptr());
    assert_ne!(first.as_ptr(), encoded_again.as_ptr());
}

#[test]
fn cached_bytes_do_not_keep_the_domain_message_alive() {
    let cache = DeliveryEncodingCache::new(MessageLimits::default(), capacity_for_one());
    let message = Arc::new(a_message());
    let weak_message = Arc::downgrade(&message);

    let _encoded = cache.encode(&message).unwrap();
    drop(message);
    let retained_message = weak_message.upgrade();

    assert!(retained_message.is_none());
}

#[test]
fn an_expired_message_is_replaced_without_reusing_its_payload() {
    let codec = FrameCodec::default();
    let cache = DeliveryEncodingCache::new(codec.into(), capacity_for_one());
    let expired_message = Arc::new(a_message());
    let next_message = Arc::new(another_message());

    let _old_bytes = cache.encode(&expired_message).unwrap();
    drop(expired_message);
    let encoded = cache.encode(&next_message).unwrap();
    let decoded = codec.decode(&encoded).unwrap().unwrap();
    let Packet::Delivery(delivery) = decoded.frame.packet else {
        panic!("the cache encodes a delivery");
    };

    assert_eq!(delivery.payload, next_message.payload);
}

#[test]
fn simultaneous_recipients_share_one_encoded_allocation() {
    let cache = DeliveryEncodingCache::new(MessageLimits::default(), capacity_for_two());
    let message = Arc::new(a_message());
    let barrier = Barrier::new(capacity_for_two().get());

    let encoded = std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            barrier.wait();
            cache.encode(&message).unwrap()
        });
        let second = scope.spawn(|| {
            barrier.wait();
            cache.encode(&message).unwrap()
        });
        [first.join().unwrap(), second.join().unwrap()]
    });

    assert_eq!(encoded[0].as_ptr(), encoded[1].as_ptr());
}

#[test]
fn failed_encoding_does_not_evict_a_valid_cached_message() {
    let message = Arc::new(a_message());
    let mut encoded = Vec::new();
    crate::request_handler::DeliveryEncoder::new(MessageLimits::default())
        .encode_into(&message, &mut encoded)
        .unwrap();
    let codec = FrameCodec::new(std::num::NonZeroUsize::new(encoded.len()).unwrap());
    let cache = DeliveryEncodingCache::new(codec.into(), capacity_for_one());
    let oversized = Arc::new(another_message());

    let before = cache.encode(&message).unwrap();
    let rejected = cache.encode(&oversized);
    let after = cache.encode(&message).unwrap();

    assert!(rejected.is_err());
    assert_eq!(before.as_ptr(), after.as_ptr());
}
