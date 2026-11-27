//! Telling presence subscribers which players are online.

use super::*;

impl Broker {
    /// Publishes player connections and disconnections on `topic_id`.
    ///
    /// A client that subscribes to the topic first receives one connected
    /// notice for every player that is already connected.
    pub fn enable_presence(&mut self, topic_id: TopicId, encoder: Box<dyn PresenceEncoder>) {
        self.topics.register_topic(topic_id, usize::MAX);
        self.presence = Some(Presence::new(topic_id, encoder));
    }

    pub(super) fn presence_topic(&self) -> Option<TopicId> {
        self.presence.as_ref().map(Presence::topic_id)
    }

    pub(super) fn encode_presence(&self, notice: PresenceNotice<'_>) -> Option<Message> {
        self.presence.as_ref()?.announcement(notice)
    }

    pub(super) fn announce(&mut self, message: Option<Message>) {
        let Some(message) = message else {
            return;
        };
        let topic_id = message.topic_id();
        if self.topics.publish(message).is_ok() {
            while let Ok(Some(_)) = self.dispatch_next_topic_message(topic_id) {}
        }
    }

    pub(super) fn announce_connected(&mut self, client_id: ClientId) {
        let message = self
            .clients
            .authenticated_identity(client_id)
            .and_then(|identity| {
                self.encode_presence(PresenceNotice::Connected {
                    client_id,
                    identity,
                })
            });
        self.announce(message);
    }

    pub(super) fn send_presence_snapshot(&mut self, subscriber_id: ClientId) {
        let notices: Vec<Message> = self
            .clients
            .authenticated_clients()
            .filter_map(|(client_id, identity)| {
                self.encode_presence(PresenceNotice::Connected {
                    client_id,
                    identity,
                })
            })
            .collect();
        for notice in notices {
            match self
                .clients
                .queue_message_for_client(subscriber_id, &Arc::new(notice))
            {
                Ok(()) => {}
                Err(QueueMessageError::MailboxFull(_)) => {
                    self.disconnect_with_reason(
                        subscriber_id,
                        ClientDisconnectReason::ResynchronizationRequired,
                    );
                    return;
                }
                Err(QueueMessageError::ClientNotConnected(_)) => return,
            }
        }
    }
}
