pub mod tls_config;

use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

pub const SERVER_NAME: &str = "localhost";
const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);

pub fn a_payload() -> Vec<u8> {
    b"a TLS transport payload".to_vec()
}

pub fn loopback_address() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 0).into()
}

pub async fn within_timeout<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(OPERATION_TIMEOUT, operation)
        .await
        .expect("the TLS exchange timed out")
}
