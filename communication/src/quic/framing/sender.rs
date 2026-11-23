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
    /// One stream per lane, opened when the lane is first used.
    reliable_streams: Vec<Option<SendStream>>,
}

impl FrameSender {
    pub(crate) fn new(connection: Connection) -> Self {
        Self {
            connection,
            reliable_streams: Vec::new(),
        }
    }

    pub async fn send(
        &mut self,
        frame: Bytes,
        reliability: Reliability,
    ) -> Result<(), SendFrameError> {
        self.send_on_lane(frame, reliability, 0).await
    }

    /// Sends a frame, placing a reliable one on the stream of `lane`.
    ///
    /// Frames on the same lane arrive in the order they were sent. Frames on
    /// different lanes travel on different streams, so a packet lost on one
    /// lane does not delay the others. Unreliable frames ignore the lane.
    pub async fn send_on_lane(
        &mut self,
        frame: Bytes,
        reliability: Reliability,
        lane: usize,
    ) -> Result<(), SendFrameError> {
        match reliability {
            Reliability::Reliable => self.send_reliably(frame, lane).await,
            Reliability::Unreliable => {
                self.connection.send_datagram(frame)?;
                Ok(())
            }
        }
    }

    async fn send_reliably(&mut self, frame: Bytes, lane: usize) -> Result<(), SendFrameError> {
        if self.reliable_streams.len() <= lane {
            self.reliable_streams.resize_with(lane + 1, || None);
        }
        if self.reliable_streams[lane].is_none() {
            self.reliable_streams[lane] = Some(self.connection.open_uni().await?);
        }
        let stream = self.reliable_streams[lane]
            .as_mut()
            .expect("the lane's stream is open");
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
