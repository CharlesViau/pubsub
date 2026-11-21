use protocol::{DecodeError, FrameCodec};
use quinn::{ReadError, RecvStream};

const LENGTH_PREFIX_BYTES: usize = size_of::<u32>();

#[derive(Debug, thiserror::Error)]
pub enum ReadFrameError {
    #[error("reading the QUIC stream failed")]
    Read(#[from] ReadError),
    #[error("the frame length is invalid")]
    Decode(#[from] DecodeError),
    #[error("the stream ended after {received} of {expected} frame bytes")]
    Truncated { received: usize, expected: usize },
}

pub struct FrameReader {
    stream: RecvStream,
    codec: FrameCodec,
    buffer: Vec<u8>,
    received: usize,
    completed: bool,
}

impl FrameReader {
    pub fn new(stream: RecvStream, codec: FrameCodec) -> Self {
        Self {
            stream,
            codec,
            buffer: vec![0; LENGTH_PREFIX_BYTES],
            received: 0,
            completed: false,
        }
    }

    pub async fn read(&mut self) -> Result<Option<&[u8]>, ReadFrameError> {
        if self.completed {
            self.buffer.resize(LENGTH_PREFIX_BYTES, 0);
            self.received = 0;
            self.completed = false;
        }

        loop {
            if !self.fill_buffer().await? {
                return Ok(None);
            }
            if self.buffer.len() > LENGTH_PREFIX_BYTES {
                self.completed = true;
                return Ok(Some(&self.buffer));
            }
            self.prepare_body()?;
        }
    }

    async fn fill_buffer(&mut self) -> Result<bool, ReadFrameError> {
        while self.received < self.buffer.len() {
            match self.stream.read(&mut self.buffer[self.received..]).await? {
                Some(received) => self.received += received,
                None if self.received == 0 => return Ok(false),
                None => {
                    return Err(ReadFrameError::Truncated {
                        received: self.received,
                        expected: self.buffer.len(),
                    });
                }
            }
        }
        Ok(true)
    }

    fn prepare_body(&mut self) -> Result<(), ReadFrameError> {
        self.codec.decode(&self.buffer)?;
        let prefix = self
            .buffer
            .as_slice()
            .try_into()
            .expect("the prefix is complete");
        let body_length =
            usize::try_from(u32::from_be_bytes(prefix)).map_err(|_| DecodeError::LengthOverflow)?;
        let frame_length = LENGTH_PREFIX_BYTES
            .checked_add(body_length)
            .ok_or(DecodeError::LengthOverflow)?;
        self.buffer.resize(frame_length, 0);
        Ok(())
    }
}
