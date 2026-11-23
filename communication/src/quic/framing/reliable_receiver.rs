use super::{FrameReader, ReadFrameError};
use protocol::FrameCodec;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::task::{Context, Poll};
use transport::quic::{Connection, ConnectionError, RecvStream};

type AcceptingStream =
    Pin<Box<dyn Future<Output = Result<RecvStream, ConnectionError>> + Send + Sync>>;

/// Waits for the peer to open its next stream.
///
/// The wait registers for a notification that is cancelled when the future is
/// dropped, so unlike stream reads it must be kept alive between polls.
fn accept_stream(connection: &Connection) -> AcceptingStream {
    let connection = connection.clone();
    Box::pin(async move { connection.accept_uni().await })
}

#[derive(Debug, thiserror::Error)]
pub enum ReceiveFrameError {
    #[error("the QUIC connection failed: {0}")]
    Connection(#[from] ConnectionError),
    #[error("reading the reliable frame failed: {0}")]
    Read(#[from] ReadFrameError),
}

/// Reads reliable frames from every stream the peer opens.
///
/// The peer may spread its frames over several streams so that a packet lost
/// on one does not hold back the others. Frames keep their order within a
/// stream; across streams they arrive as the network delivers them.
pub(crate) struct FrameReceiver {
    connection: Connection,
    codec: FrameCodec,
    accepting: AcceptingStream,
    readers: Vec<FrameReader>,
    next_reader: usize,
}

impl FrameReceiver {
    pub(in crate::quic) fn new(connection: Connection, codec: FrameCodec) -> Self {
        Self {
            accepting: accept_stream(&connection),
            connection,
            codec,
            readers: Vec::new(),
            next_reader: 0,
        }
    }

    /// Returns the next complete frame from any stream, or `None` when a
    /// stream ended. Dropping the returned future loses nothing.
    pub(crate) async fn read(&mut self) -> Result<Option<&[u8]>, ReceiveFrameError> {
        let ready = poll_fn(|context| self.poll_frame(context)).await?;
        Ok(ready.map(|reader| self.readers[reader].frame()))
    }

    fn poll_frame(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<Option<usize>, ReceiveFrameError>> {
        let accept_error = self.poll_new_streams(context);
        let readers = self.readers.len();
        for offset in 0..readers {
            let reader = (self.next_reader + offset) % readers;
            let outcome = pin!(self.readers[reader].ready()).poll(context);
            match outcome {
                Poll::Ready(Ok(true)) => {
                    self.next_reader = (reader + 1) % readers;
                    return Poll::Ready(Ok(Some(reader)));
                }
                Poll::Ready(Ok(false)) => return Poll::Ready(Ok(None)),
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error.into())),
                Poll::Pending => {}
            }
        }
        match accept_error {
            Some(error) => Poll::Ready(Err(error.into())),
            None => Poll::Pending,
        }
    }

    /// Adopts every stream the peer has opened so far. A failed connection is
    /// reported only after the streams already open have been drained.
    fn poll_new_streams(&mut self, context: &mut Context<'_>) -> Option<ConnectionError> {
        loop {
            let accepted = match self.accepting.as_mut().poll(context) {
                Poll::Ready(accepted) => accepted,
                Poll::Pending => return None,
            };
            self.accepting = accept_stream(&self.connection);
            match accepted {
                Ok(stream) => self.readers.push(FrameReader::new(stream, self.codec)),
                Err(error) => return Some(error),
            }
        }
    }
}
