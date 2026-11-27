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
        let mut guard = FrameWriteGuard {
            stream: &mut self.sending,
            completed: false,
        };
        guard.stream.write_all(frame).await?;
        guard.completed = true;
        Ok(())
    }

    pub(crate) fn finish(&mut self) -> Result<(), ClosedStream> {
        self.sending.finish()
    }

    pub(crate) async fn stopped(&self) -> Result<Option<VarInt>, StoppedError> {
        self.sending.stopped().await
    }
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
