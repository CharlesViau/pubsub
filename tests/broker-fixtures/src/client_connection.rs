use broker::{ClientConnection, ClientDisconnectReason, ClientTraffic};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

pub fn an_open_connection() -> Arc<dyn ClientConnection> {
    Arc::new(TestClientConnection {
        open: AtomicBool::new(true),
    })
}

struct TestClientConnection {
    open: AtomicBool,
}

impl ClientConnection for TestClientConnection {
    fn is_open(&self) -> bool {
        self.open.load(Ordering::Relaxed)
    }

    fn request_delivery(&self) {}

    fn close(&self, _reason: ClientDisconnectReason) {
        self.open.store(false, Ordering::Relaxed);
    }

    fn traffic(&self) -> ClientTraffic {
        ClientTraffic::default()
    }
}
