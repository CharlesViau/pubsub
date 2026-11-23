use crate::payload::{HEADER_BYTES, Payload, Sample, decode, validate_body};

const PUBLISHER_ID: usize = 2;
const SEQUENCE: u64 = 7;
const SCHEDULED_NS: u64 = 1_000_000;
const SENT_NS: u64 = 1_000_123;
const BODY_BYTES: usize = 3;
const WRAPPING_PUBLISHER_ID: usize = 255;
const GOLDEN_HEADER: [u8; 32] = [
    2, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 64, 66, 15, 0, 0, 0, 0, 0, 187, 66, 15, 0, 0,
    0, 0, 0,
];

#[test]
fn decoding_reads_the_four_little_endian_header_fields() {
    let sample = decode(&GOLDEN_HEADER).unwrap();

    assert_eq!(
        sample,
        Sample {
            publisher_id: PUBLISHER_ID as u64,
            sequence: SEQUENCE,
            scheduled_ns: SCHEDULED_NS,
            sent_ns: SENT_NS,
        }
    );
}

#[test]
fn preparing_a_payload_writes_the_independent_golden_header() {
    let mut payload = Payload::new(PUBLISHER_ID, HEADER_BYTES);

    let encoded = payload.prepare(SEQUENCE, SCHEDULED_NS, SENT_NS);

    assert_eq!(encoded, GOLDEN_HEADER);
}

#[test]
fn a_truncated_header_is_rejected() {
    let truncated = &GOLDEN_HEADER[..GOLDEN_HEADER.len() - 1];

    let result = decode(truncated);

    assert!(result.is_err());
}

#[test]
fn the_body_pattern_wraps_at_the_byte_boundary() {
    let mut payload = Payload::new(WRAPPING_PUBLISHER_ID, HEADER_BYTES + BODY_BYTES);

    let body = &payload.prepare(SEQUENCE, SCHEDULED_NS, SENT_NS)[HEADER_BYTES..];

    assert_eq!(body, [255, 0, 1]);
}

#[test]
fn the_body_is_validated_against_the_publisher_and_position() {
    let mut input = GOLDEN_HEADER.to_vec();
    input.extend_from_slice(&[2, 3, 4]);

    let valid = validate_body(&input, PUBLISHER_ID as u64);

    assert!(valid);
}

#[test]
fn a_corrupted_body_is_rejected() {
    let mut input = GOLDEN_HEADER.to_vec();
    input.extend_from_slice(&[2, 3, 0]);

    let valid = validate_body(&input, PUBLISHER_ID as u64);

    assert!(!valid);
}

#[test]
fn a_payload_without_body_bytes_is_valid() {
    let valid = validate_body(&GOLDEN_HEADER, PUBLISHER_ID as u64);

    assert!(valid);
}

#[test]
fn validating_a_truncated_payload_fails_without_panicking() {
    let truncated = &GOLDEN_HEADER[..GOLDEN_HEADER.len() - 1];

    let valid = validate_body(truncated, PUBLISHER_ID as u64);

    assert!(!valid);
}

#[test]
fn preparing_the_next_message_reuses_the_payload_allocation() {
    let mut payload = Payload::new(PUBLISHER_ID, HEADER_BYTES + BODY_BYTES);
    let first_allocation = payload.prepare(SEQUENCE, SCHEDULED_NS, SENT_NS).as_ptr();

    let next_allocation = payload
        .prepare(SEQUENCE + 1, SCHEDULED_NS + 1, SENT_NS + 1)
        .as_ptr();

    assert_eq!(first_allocation, next_allocation);
}
