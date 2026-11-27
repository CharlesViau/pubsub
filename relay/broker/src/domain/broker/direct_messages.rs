//! Messages a service addresses to one client instead of a topic.

use super::*;

impl Broker {
    /// Queues a message for one connected client without going through a topic.
    ///
    /// Only services may address clients directly. A reliable message that
    /// does not fit the recipient's mailbox disconnects the recipient, exactly
    /// as a reliable topic message would.
    pub fn request_send_to_client(
        &mut self,
        requester_id: ClientId,
        client_id: ClientId,
        mut message: Message,
    ) -> Result<(), RequestPublishError> {
        if let Err(error) = self
            .clients
            .authorize_publication_permission_request(requester_id)
        {
            return Err(RequestPublishError::from_permission_error(error, message));
        }
        let Some(direct_topic) = self.settings.direct_topic else {
            return Err(RequestPublishError::Unauthorized {
                client_id: requester_id,
                message,
            });
        };
        if self.clients.ensure_connected(client_id).is_err() {
            return Err(RequestPublishError::ClientNotConnected { client_id, message });
        }
        message.set_topic_id(direct_topic);
        message.set_sender(Some(requester_id));
        let reliability = message.reliability();
        let queued = self
            .clients
            .queue_message_for_client(client_id, &Arc::new(message));
        if matches!(queued, Err(QueueMessageError::MailboxFull(_)))
            && reliability == Reliability::Reliable
        {
            self.disconnect_with_reason(
                client_id,
                ClientDisconnectReason::ResynchronizationRequired,
            );
        }
        Ok(())
    }
}
