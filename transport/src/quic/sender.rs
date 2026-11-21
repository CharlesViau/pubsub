use bytes::Bytes;
use protocol::Reliability;
use quinn::{Connection, ConnectionError, SendDatagramError, SendStream, VarInt, WriteError};

const INCOMPLETE_RELIABLE_FRAME: VarInt = VarInt::from_u32(1);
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
    pub fn new(connection: Connection) -> Self {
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
            Reliability::Reliable => self.send_reliably(&frame).await,
            Reliability::Unreliable => {
                self.connection.send_datagram(frame)?;
                Ok(())
            }
        }
    }

    async fn send_reliably(&mut self, frame: &[u8]) -> Result<(), SendFrameError> {
        if self.reliable_stream.is_none() {
            self.reliable_stream = Some(self.connection.open_uni().await?);
        }
        let stream = self
            .reliable_stream
            .as_mut()
            .expect("the reliable stream is open");
        ReliableWriteGuard::write_all(&self.connection, stream, frame).await?;
        Ok(())
    }
}

struct ReliableWriteGuard<'a> {
    connection: &'a Connection,
    completed: bool,
}

impl<'a> ReliableWriteGuard<'a> {
    async fn write_all(
        connection: &'a Connection,
        stream: &mut SendStream,
        frame: &[u8],
    ) -> Result<(), WriteError> {
        let mut write = Self {
            connection,
            completed: false,
        };
        stream.write_all(frame).await?;
        write.completed = true;
        Ok(())
    }
}

impl Drop for ReliableWriteGuard<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.connection
                .close(INCOMPLETE_RELIABLE_FRAME, INCOMPLETE_RELIABLE_FRAME_REASON);
        }
    }
}
