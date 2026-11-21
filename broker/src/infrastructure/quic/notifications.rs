use crate::domain::client::ClientId;
use crate::domain::client_registry::DispatchReport;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

#[derive(Clone, Default)]
pub(super) struct DeliveryNotifications {
    clients: Arc<Mutex<HashMap<ClientId, Arc<Notify>>>>,
}

impl DeliveryNotifications {
    pub(super) fn register(&self, client_id: ClientId) -> Arc<Notify> {
        self.clients
            .lock()
            .expect("delivery notifications remain accessible")
            .entry(client_id)
            .or_default()
            .clone()
    }

    pub(super) fn remove(&self, client_id: ClientId) {
        self.clients
            .lock()
            .expect("delivery notifications remain accessible")
            .remove(&client_id);
    }

    pub(super) fn notify(&self, reports: &[DispatchReport]) {
        let clients = self
            .clients
            .lock()
            .expect("delivery notifications remain accessible");
        for client_id in reports.iter().flat_map(|report| &report.queued_client_ids) {
            if let Some(ready) = clients.get(client_id) {
                ready.notify_one();
            }
        }
    }
}
