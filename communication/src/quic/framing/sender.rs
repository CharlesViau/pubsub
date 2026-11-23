use bytes::Bytes;
use protocol::Reliability;
use transport::quic::{
    Connection, ConnectionError, SendDatagramError, SendStream, VarInt, WriteError,
};

const INCOMPLETE_RELIABLE_FRAME_CODE: VarInt = VarInt::from_u32(1);
const INCOMPLETE_RELIABLE_FRAME_REASON: &[u8] = b"reliable frame write did not complete";

#[derive(Debug, thiserror::Error)]
pub enum SendFrameError {
    #[error("the QUIC connection failed: {0}")]
    Connection(#[from] ConnectionError),
    #[error("writing the reliable frame failed: {0}")]
    Write(#[from] WriteError),
    #[error("sending the unreliable frame failed: {0}")]
    Datagram(#[from] SendDatagramError),
}

pub struct FrameSender {
    connection: Connection,
    reliable_stream: Option<SendStream>,
}

impl FrameSender {
    pub(crate) fn new(connection: Connection) -> Self {
        Self {
            connection,
            reliable_stream: None,
        }
    }

    pub async fn send(
        &mut self,
        frame: Bytes,
        reliability: Reliability,
    ) -> Result<(), SendFrameError> {
        match reliability {
            Reliability::Reliable => self.send_reliably(frame).await,
            Reliability::Unreliable => {
                self.connection.send_datagram(frame)?;
                Ok(())
            }
        }
    }

    async fn send_reliably(&mut self, frame: Bytes) -> Result<(), SendFrameError> {
        if self.reliable_stream.is_none() {
            self.reliable_stream = Some(self.connection.open_uni().await?);
        }
        let stream = self
            .reliable_stream
            .as_mut()
            .expect("the reliable stream is open");
        ReliableWriteGuard::write_frame(&self.connection, stream, frame).await?;
        Ok(())
    }
}

struct ReliableWriteGuard<'a> {
    connection: &'a Connection,
    frame_written: bool,
}

impl<'a> ReliableWriteGuard<'a> {
    async fn write_frame(
        connection: &'a Connection,
        stream: &mut SendStream,
        frame: Bytes,
    ) -> Result<(), WriteError> {
        let mut guard = Self {
            connection,
            frame_written: false,
        };
        if !frame.is_empty() {
            stream.write_chunk(frame).await?;
        }
        guard.frame_written = true;
        Ok(())
    }
}

impl Drop for ReliableWriteGuard<'_> {
    fn drop(&mut self) {
        if !self.frame_written && self.connection.close_reason().is_none() {
            self.connection.close(
                INCOMPLETE_RELIABLE_FRAME_CODE,
                INCOMPLETE_RELIABLE_FRAME_REASON,
            );
        }
    }
}
