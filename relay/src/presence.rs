use broker::{ClientDisconnectReason, PresenceEncoder, PresenceNotice};
use communication::{ClientId, ConnectedClient, DisconnectReason, PresenceEvent};
use std::time::UNIX_EPOCH;

/// Encodes broker presence notices as the protocol's [`PresenceEvent`]s.
pub(crate) struct WirePresenceEncoder;

impl PresenceEncoder for WirePresenceEncoder {
    fn encode(&self, notice: PresenceNotice<'_>) -> Option<Vec<u8>> {
        let event = match notice {
            PresenceNotice::Connected {
                client_id,
                identity,
            } => PresenceEvent::Connected(ConnectedClient {
                client_id: ClientId(client_id.0),
                issuer: identity.issuer(),
                subject: identity.subject(),
                expires_at_unix_seconds: identity
                    .expires_at()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |since_epoch| since_epoch.as_secs()),
            }),
            PresenceNotice::Disconnected { client_id, reason } => PresenceEvent::Disconnected {
                client_id: ClientId(client_id.0),
                reason: match reason {
                    ClientDisconnectReason::Disconnected => DisconnectReason::Closed,
                    ClientDisconnectReason::ResynchronizationRequired => {
                        DisconnectReason::ResynchronizationRequired
                    }
                    ClientDisconnectReason::DisconnectedByService => {
                        DisconnectReason::DisconnectedByService
                    }
                },
            },
        };
        event.encode().ok()
    }
}
