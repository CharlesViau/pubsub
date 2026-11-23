pub(super) const QUANTIZED_TAG: u8 = 0;
pub(super) const RAW_F32_TAG: u8 = 1;
const TAG_LENGTH: usize = size_of::<u8>();
const QUANTIZED_LENGTH: usize = TAG_LENGTH + size_of::<u16>();
const RAW_F32_LENGTH: usize = TAG_LENGTH + size_of::<f32>();

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncodedF32 {
    bytes: [u8; RAW_F32_LENGTH],
    length: u8,
}

impl EncodedF32 {
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes[..usize::from(self.length)]
    }

    pub(super) fn quantized(payload: [u8; size_of::<u16>()]) -> Self {
        let mut bytes = [0; RAW_F32_LENGTH];
        bytes[0] = QUANTIZED_TAG;
        bytes[TAG_LENGTH..QUANTIZED_LENGTH].copy_from_slice(&payload);
        Self {
            bytes,
            length: QUANTIZED_LENGTH as u8,
        }
    }

    pub(super) fn raw(value: f32) -> Self {
        let mut bytes = [0; RAW_F32_LENGTH];
        bytes[0] = RAW_F32_TAG;
        bytes[TAG_LENGTH..].copy_from_slice(&value.to_le_bytes());
        Self {
            bytes,
            length: RAW_F32_LENGTH as u8,
        }
    }
}
