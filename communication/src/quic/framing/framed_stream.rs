use super::{FrameReader, ReadFrameError};
use protocol::{ABANDONED_FRAME_STREAM_CODE, FrameCodec};
use transport::quic::{ClosedStream, RecvStream, SendStream, StoppedError, VarInt, WriteError};

pub(crate) struct FramedStream {
    receiving: FrameReader,
    sending: SendStream,
}

impl FramedStream {
    pub(in crate::quic) fn new(
        sending: SendStream,
        receiving: RecvStream,
        codec: FrameCodec,
    ) -> Self {
        Self {
            receiving: FrameReader::new(receiving, codec),
            sending,
        }
    }

    pub(crate) async fn start_frame(&mut self) -> Result<bool, ReadFrameError> {
        self.receiving.start_frame().await
    }

    pub(crate) async fn read(&mut self) -> Result<Option<&[u8]>, ReadFrameError> {
        self.receiving.read().await
    }

    pub(crate) async fn write(&mut self, frame: &[u8]) -> Result<(), WriteError> {
        write_frames(&mut self.sending, frame).await
    }

    /// Writes `frames` and, at the same time, lets `answers` read what the
    /// peer sends back.
    ///
    /// A peer that answers each frame as it reads it stops reading once its
    /// answers are no longer collected. Writing everything first and reading
    /// afterwards therefore stalls as soon as the frames and their answers
    /// are both larger than the windows of the stream: each end waits for
    /// the other to make room.
    pub(crate) async fn exchange<Answers, Error>(
        &mut self,
        frames: &[u8],
        answers: impl AsyncFnOnce(&mut FrameReader) -> Result<Answers, Error>,
    ) -> Result<Answers, Error>
    where
        Error: From<WriteError>,
    {
        let writing = async {
            write_frames(&mut self.sending, frames)
                .await
                .map_err(Error::from)
        };
        let ((), answers) = tokio::try_join!(writing, answers(&mut self.receiving))?;
        Ok(answers)
    }

    pub(crate) fn finish(&mut self) -> Result<(), ClosedStream> {
        self.sending.finish()
    }

    pub(crate) async fn stopped(&self) -> Result<Option<VarInt>, StoppedError> {
        self.sending.stopped().await
    }
}

/// Writes whole frames, or resets the stream: a frame cut short would be
/// read as the start of the next one.
async fn write_frames(stream: &mut SendStream, frames: &[u8]) -> Result<(), WriteError> {
    let mut guard = FrameWriteGuard {
        stream,
        completed: false,
    };
    guard.stream.write_all(frames).await?;
    guard.completed = true;
    Ok(())
}

struct FrameWriteGuard<'a> {
    stream: &'a mut SendStream,
    completed: bool,
}

impl Drop for FrameWriteGuard<'_> {
    fn drop(&mut self) {
        if !self.completed {
            let _ = self
                .stream
                .reset(VarInt::from_u32(ABANDONED_FRAME_STREAM_CODE));
        }
    }
}
