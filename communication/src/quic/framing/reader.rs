use crate::{MessageDecodeError, MessageLimits};
use protocol::{FrameCodec, MIN_FRAME_LENGTH_PREFIX_BYTES};
use transport::quic::{ReadError, RecvStream};

#[derive(Debug, thiserror::Error)]
pub enum ReadFrameError {
    #[error("reading the QUIC stream failed")]
    Read(#[from] ReadError),
    #[error("the frame length is invalid")]
    Decode(#[from] MessageDecodeError),
    #[error("the stream ended after {received} of {expected} frame bytes")]
    Truncated { received: usize, expected: usize },
}

pub(crate) struct FrameReader {
    stream: RecvStream,
    codec: FrameCodec,
    buffer: Vec<u8>,
    received_bytes: usize,
    phase: ReadPhase,
}

enum ReadPhase {
    Prefix,
    Body,
    Complete,
}

impl FrameReader {
    pub(crate) fn new(stream: RecvStream, limits: impl Into<MessageLimits>) -> Self {
        Self {
            stream,
            codec: limits.into().codec(),
            buffer: vec![0; MIN_FRAME_LENGTH_PREFIX_BYTES],
            received_bytes: 0,
            phase: ReadPhase::Prefix,
        }
    }

    pub(crate) async fn start_frame(&mut self) -> Result<bool, ReadFrameError> {
        self.reset_completed_frame();
        if self.received_bytes != 0 {
            return Ok(true);
        }
        self.read_available().await
    }

    pub(crate) async fn read(&mut self) -> Result<Option<&[u8]>, ReadFrameError> {
        if self.ready().await? {
            Ok(Some(self.frame()))
        } else {
            Ok(None)
        }
    }

    /// Reads until the next frame is complete, discarding the previous one.
    /// Returns `false` when the stream ended between frames.
    ///
    /// Progress is kept in the reader, so the returned future may be dropped
    /// and the call repeated without losing bytes.
    pub(crate) async fn ready(&mut self) -> Result<bool, ReadFrameError> {
        self.reset_completed_frame();

        loop {
            if !self.fill_buffer().await? {
                return Ok(false);
            }
            if matches!(self.phase, ReadPhase::Body) {
                self.phase = ReadPhase::Complete;
                return Ok(true);
            }
            self.prepare_next_read()?;
        }
    }

    /// The frame completed by the last successful [`Self::ready`].
    pub(crate) fn frame(&self) -> &[u8] {
        &self.buffer
    }

    fn reset_completed_frame(&mut self) {
        if matches!(self.phase, ReadPhase::Complete) {
            self.buffer.resize(MIN_FRAME_LENGTH_PREFIX_BYTES, 0);
            self.received_bytes = 0;
            self.phase = ReadPhase::Prefix;
        }
    }

    async fn fill_buffer(&mut self) -> Result<bool, ReadFrameError> {
        while self.received_bytes < self.buffer.len() {
            if self.read_available().await? {
                continue;
            }
            if self.received_bytes == 0 {
                return Ok(false);
            }
            return Err(ReadFrameError::Truncated {
                received: self.received_bytes,
                expected: self.buffer.len(),
            });
        }
        Ok(true)
    }

    async fn read_available(&mut self) -> Result<bool, ReadFrameError> {
        let Some(bytes_read) = self
            .stream
            .read(&mut self.buffer[self.received_bytes..])
            .await?
        else {
            return Ok(false);
        };
        self.received_bytes += bytes_read;
        Ok(true)
    }

    fn prepare_next_read(&mut self) -> Result<(), ReadFrameError> {
        let prefix_length = self.codec.required_prefix_length(&self.buffer);
        if self.buffer.len() < prefix_length {
            self.buffer.resize(prefix_length, 0);
            return Ok(());
        }
        let frame_length = self
            .codec
            .declared_frame_length(&self.buffer)
            .map_err(MessageDecodeError::from)?
            .expect("the prefix is complete");
        self.buffer.resize(frame_length, 0);
        self.phase = ReadPhase::Body;
        Ok(())
    }
}
