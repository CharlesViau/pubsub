use super::SessionError;
use super::encoding::EncodedDeliveries;
use crate::application::broker_task::TakeNextMessageForClient;
use crate::domain::client::ClientId;
use crate::domain::message::{Message, Reliability};
use crate::infrastructure::tokio_broker::BrokerHandle;
use bytes::Bytes;
use std::sync::Arc;
use tokio::sync::Notify;
use transport::quic::{Connection, FrameSender, SendDatagramError, SendFrameError};

pub(super) async fn deliver_messages(
    connection: &Connection,
    handle: &BrokerHandle,
    client_id: ClientId,
    ready: Arc<Notify>,
    encoded: Arc<EncodedDeliveries>,
) -> Result<(), SessionError> {
    let mut sender = FrameSender::new(connection.clone());

    loop {
        let notified = ready.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        while let Some(message) = take_next_message(handle, client_id).await? {
            let frame = encoded.encode(&message)?;
            send_delivery(&mut sender, frame, message.reliability).await?;
        }

        tokio::select! {
            _ = notified => {}
            error = connection.closed() => return Err(error.into()),
        }
    }
}

async fn take_next_message(
    handle: &BrokerHandle,
    client_id: ClientId,
) -> Result<Option<Arc<Message>>, SessionError> {
    let response = handle
        .send(TakeNextMessageForClient { client_id })
        .await
        .map_err(|_| SessionError::BrokerClosed)?;
    response
        .await
        .map_err(|_| SessionError::ReplyLost)?
        .map_err(|_| SessionError::ClientNotConnected)
}

fn reliability(value: Reliability) -> protocol::Reliability {
    match value {
        Reliability::Reliable => protocol::Reliability::Reliable,
        Reliability::Unreliable => protocol::Reliability::Unreliable,
    }
}

async fn send_delivery(
    sender: &mut FrameSender,
    frame: Bytes,
    delivery_reliability: Reliability,
) -> Result<(), SessionError> {
    match sender.send(frame, reliability(delivery_reliability)).await {
        Ok(())
        | Err(SendFrameError::Datagram(
            SendDatagramError::TooLarge
            | SendDatagramError::UnsupportedByPeer
            | SendDatagramError::Disabled,
        )) => Ok(()),
        Err(error) => Err(error.into()),
    }
}
