use crate::domain::client::ClientId;
use crate::domain::message::Message;

pub(crate) struct Dispatch {
    pub message: Message,
    pub recipient_ids: Vec<ClientId>,
}
