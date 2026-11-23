use super::{FrameReader, ReadFrameError};
use protocol::FrameCodec;
use transport::quic::{Connection, ConnectionError};

#[derive(Debug, thiserror::Error)]
pub enum ReceiveFrameError {
    #[error("the QUIC connection failed: {0}")]
    Connection(#[from] ConnectionError),
    #[error("reading the reliable frame failed: {0}")]
    Read(#[from] ReadFrameError),
}

pub(crate) struct FrameReceiver {
    connection: Connection,
    codec: FrameCodec,
    reader: Option<FrameReader>,
}

impl FrameReceiver {
    pub(in crate::quic) fn new(connection: Connection, codec: FrameCodec) -> Self {
        Self {
            connection,
            codec,
            reader: None,
        }
    }

    pub(crate) async fn read(&mut self) -> Result<Option<&[u8]>, ReceiveFrameError> {
        if self.reader.is_none() {
            let stream = self.connection.accept_uni().await?;
            self.reader = Some(FrameReader::new(stream, self.codec));
        }
        Ok(self
            .reader
            .as_mut()
            .expect("the reliable stream is open")
            .read()
            .await?)
    }
}
