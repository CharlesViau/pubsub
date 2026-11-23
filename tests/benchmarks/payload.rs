const HEADER_FIELDS: usize = 4;
const FIELD_BYTES: usize = size_of::<u64>();

pub const HEADER_BYTES: usize = HEADER_FIELDS * FIELD_BYTES;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sample {
    pub publisher_id: u64,
    pub sequence: u64,
    pub scheduled_ns: u64,
    pub sent_ns: u64,
}

pub struct Payload {
    publisher_id: u64,
    bytes: Vec<u8>,
}

impl Payload {
    pub fn new(publisher_id: usize, size: usize) -> Self {
        assert!(
            size >= HEADER_BYTES,
            "payload must fit the measurement header"
        );
        let publisher_id = u64::try_from(publisher_id).expect("publisher identifier fits u64");
        let mut bytes = vec![0; size];
        for (index, byte) in bytes[HEADER_BYTES..].iter_mut().enumerate() {
            *byte = body_byte(publisher_id, index);
        }
        Self {
            publisher_id,
            bytes,
        }
    }

    pub fn prepare(&mut self, sequence: u64, scheduled_ns: u64, sent_ns: u64) -> &[u8] {
        let fields = [self.publisher_id, sequence, scheduled_ns, sent_ns];
        for (field, value) in self.bytes[..HEADER_BYTES]
            .as_chunks_mut::<FIELD_BYTES>()
            .0
            .iter_mut()
            .zip(fields)
        {
            field.copy_from_slice(&value.to_le_bytes());
        }
        &self.bytes
    }
}

pub fn decode(input: &[u8]) -> Result<Sample, String> {
    let header = input.get(..HEADER_BYTES).ok_or_else(|| {
        format!("payload is shorter than its {HEADER_BYTES}-byte measurement header")
    })?;
    let [publisher_id, sequence, scheduled_ns, sent_ns]: [u64; HEADER_FIELDS] =
        std::array::from_fn(|index| read_field(header, index));
    Ok(Sample {
        publisher_id,
        sequence,
        scheduled_ns,
        sent_ns,
    })
}

pub fn validate_body(input: &[u8], publisher_id: u64) -> bool {
    let Some(body) = input.get(HEADER_BYTES..) else {
        return false;
    };
    body.iter()
        .enumerate()
        .all(|(index, &byte)| byte == body_byte(publisher_id, index))
}

fn read_field(header: &[u8], index: usize) -> u64 {
    let start = index * FIELD_BYTES;
    let bytes = header[start..start + FIELD_BYTES]
        .try_into()
        .expect("the fixed header contains complete integer fields");
    u64::from_le_bytes(bytes)
}

fn body_byte(publisher_id: u64, index: usize) -> u8 {
    (publisher_id as u8).wrapping_add(index as u8)
}
