//! The one game message of the demo: where an entity is.
//!
//! It is written by hand here. In the game this conversion will be generated
//! from annotations on the component.

use crate::cast::Problem;
use protocol::quantization::QuantizedF32Codec;
use std::ops::RangeInclusive;

const AXES: usize = 3;
const BYTES_FOR_AN_AXIS: usize = 2;
/// Three numbers of four bytes each.
pub const BYTES_IN_MEMORY: usize = AXES * size_of::<f32>();
/// One byte for the entity, then two for each axis.
pub const BYTES_SENT: usize = 1 + AXES * BYTES_FOR_AN_AXIS;
/// The zone is 4 km wide.
const ZONE_METRES: RangeInclusive<f32> = 0.0..=4000.0;
/// A position is sent to the nearest 10 cm.
const PRECISION_METRES: f64 = 0.1;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PositionUpdate {
    pub entity: u8,
    pub position: [f32; AXES],
}

impl PositionUpdate {
    pub fn to_bytes(self) -> Result<Vec<u8>, Problem> {
        let codec = codec();
        let mut bytes = Vec::with_capacity(BYTES_SENT);
        bytes.push(self.entity);
        for axis in self.position {
            bytes.extend(codec.encode(axis)?);
        }
        Ok(bytes)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Problem> {
        let (&entity, axes) = bytes
            .split_first()
            .filter(|_| bytes.len() == BYTES_SENT)
            .ok_or("a position update has the wrong length")?;
        let codec = codec();
        let mut position = [0.0; AXES];
        for (axis, sent) in position
            .iter_mut()
            .zip(axes.chunks_exact(BYTES_FOR_AN_AXIS))
        {
            *axis = codec.decode([sent[0], sent[1]])?;
        }
        Ok(Self { entity, position })
    }
}

fn codec() -> QuantizedF32Codec {
    QuantizedF32Codec::new(ZONE_METRES, PRECISION_METRES)
        .expect("a 4 km zone at 10 cm has fewer positions than two bytes can number")
}
