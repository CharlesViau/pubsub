use super::ClientError;
use super::delivery_encoding_cache::DeliveryEncodingCache;
use crate::reliability::delivery_reliability;
use broker::commands::NextDeliveryBatch;
use broker::{
    BrokerHandle, ClientConnection, ClientDisconnectReason, ClientId, ClientTraffic, DeliveryBatch,
    DeliveryReceipt, Message, Reliability,
};
use bytes::Bytes;
use communication::quic::{
    CloseReason, FrameSender, QuicConnection, SendDatagramError, SendFrameError,
};
use std::num::NonZeroUsize;
use std::sync::Arc;
use tokio::sync::Notify;
use tokio::sync::futures::Notified;

pub(super) struct QuicClientConnection {
    connection: QuicConnection,
    ready: Notify,
}

impl QuicClientConnection {
    pub(super) fn new(connection: QuicConnection) -> Self {
        Self {
            connection,
            ready: Notify::new(),
        }
    }

    pub(super) fn connection(&self) -> &QuicConnection {
        &self.connection
    }

    pub(super) fn delivery_ready(&self) -> Notified<'_> {
        self.ready.notified()
    }

    pub(super) async fn deliver_messages(
        &self,
        broker_handle: &BrokerHandle,
        client_id: ClientId,
        delivery_cache: Arc<DeliveryEncodingCache>,
        max_messages: NonZeroUsize,
    ) -> Result<(), ClientError> {
        let mut sender = self.connection.frame_sender();
        let mut completed = None;

        loop {
            tokio::select! {
                _ = self.delivery_ready() => {}
                error = self.connection.closed() => return Err(error.into()),
            }

            while let Some(batch) =
                next_delivery_batch(broker_handle, client_id, completed.take(), max_messages)
                    .await?
            {
                let (messages, receipt) = batch.into_parts();
                send_batch(&mut sender, &delivery_cache, messages).await?;
                completed = Some(receipt);
            }
        }
    }
}

impl ClientConnection for QuicClientConnection {
    fn is_open(&self) -> bool {
        self.connection.ensure_open().is_ok()
    }

    fn request_delivery(&self) {
        self.ready.notify_one();
    }

    fn close(&self, reason: ClientDisconnectReason) {
        if self.connection.ensure_open().is_err() {
            return;
        }
        match reason {
            ClientDisconnectReason::Disconnected => {
                self.connection.close(1_u32.into(), b"client disconnected");
            }
            ClientDisconnectReason::ResynchronizationRequired => {
                self.connection
                    .close_with_reason(CloseReason::ResynchronizationRequired);
            }
        }
    }

    fn traffic(&self) -> ClientTraffic {
        let sent = self.connection.stats().udp_tx;
        ClientTraffic {
            udp_bytes_sent: sent.bytes,
            udp_datagrams_sent: sent.datagrams,
        }
    }
}

async fn next_delivery_batch(
    broker_handle: &BrokerHandle,
    client_id: ClientId,
    completed: Option<DeliveryReceipt>,
    max_messages: NonZeroUsize,
) -> Result<Option<DeliveryBatch>, ClientError> {
    broker_handle
        .request(NextDeliveryBatch {
            client_id,
            completed,
            max_messages,
        })
        .await?
        .map_err(ClientError::from)
}

async fn send_batch(
    sender: &mut FrameSender,
    delivery_cache: &DeliveryEncodingCache,
    messages: Vec<Arc<Message>>,
) -> Result<(), ClientError> {
    for message in messages {
        let frame = delivery_cache.encode(&message)?;
        send_delivery(sender, frame, message.reliability).await?;
    }
    Ok(())
}

async fn send_delivery(
    sender: &mut FrameSender,
    frame: Bytes,
    reliability: Reliability,
) -> Result<(), ClientError> {
    match sender.send(frame, delivery_reliability(reliability)).await {
        Ok(())
        | Err(SendFrameError::Datagram(
            SendDatagramError::TooLarge
            | SendDatagramError::UnsupportedByPeer
            | SendDatagramError::Disabled,
        )) => Ok(()),
        Err(error) => Err(error.into()),
    }
}
