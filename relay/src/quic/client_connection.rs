use super::ClientError;
use super::delivery_encoding_cache::DeliveryEncodingCache;
use crate::metrics::{RelayMetrics, count};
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
    metrics: Arc<RelayMetrics>,
}

impl QuicClientConnection {
    pub(super) fn new(connection: QuicConnection) -> Self {
        Self {
            connection,
            ready: Notify::new(),
            metrics: Arc::default(),
        }
    }

    pub(super) fn with_metrics(mut self, metrics: Arc<RelayMetrics>) -> Self {
        self.metrics = metrics;
        self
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
        reliable_lanes: NonZeroUsize,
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
                let lanes = Lanes {
                    sender: &mut sender,
                    count: reliable_lanes,
                };
                send_batch(lanes, &delivery_cache, messages, &self.metrics).await?;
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
                count(&self.metrics.slow_clients_disconnected);
                tracing::debug!("a reliable message overflowed a client mailbox; disconnecting it");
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
        .request_delivery(NextDeliveryBatch {
            client_id,
            completed,
            max_messages,
        })
        .await?
        .map_err(ClientError::from)
}

/// The streams a client's reliable deliveries are spread over.
struct Lanes<'a> {
    sender: &'a mut FrameSender,
    count: NonZeroUsize,
}

impl Lanes<'_> {
    /// Messages of one topic always share a lane, which keeps them in order.
    fn lane_of(&self, message: &Message) -> usize {
        message.topic_id.0 as usize % self.count
    }
}

async fn send_batch(
    lanes: Lanes<'_>,
    delivery_cache: &DeliveryEncodingCache,
    messages: Vec<Arc<Message>>,
    metrics: &RelayMetrics,
) -> Result<(), ClientError> {
    for message in messages {
        let frame = delivery_cache.encode(&message)?;
        let lane = lanes.lane_of(&message);
        send_delivery(lanes.sender, frame, message.reliability, lane, metrics).await?;
    }
    Ok(())
}

/// Sends one delivery. An unreliable delivery that cannot travel as a
/// datagram is dropped, which is allowed for unreliable traffic, but counted
/// so that oversized publications do not vanish unnoticed.
async fn send_delivery(
    sender: &mut FrameSender,
    frame: Bytes,
    reliability: Reliability,
    lane: usize,
    metrics: &RelayMetrics,
) -> Result<(), ClientError> {
    let frame_bytes = frame.len();
    match sender
        .send_on_lane(frame, delivery_reliability(reliability), lane)
        .await
    {
        Ok(()) => Ok(()),
        Err(SendFrameError::Datagram(
            reason @ (SendDatagramError::TooLarge
            | SendDatagramError::UnsupportedByPeer
            | SendDatagramError::Disabled),
        )) => {
            count(&metrics.unreliable_deliveries_dropped);
            tracing::trace!(frame_bytes, %reason, "dropped an unreliable delivery");
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}
