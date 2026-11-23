use super::{State, respond};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex, split};

const FRAGMENT_CAPACITY: usize = 1;
const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) async fn send_fragmented_request(state: &State, request: &[u8]) -> (bool, Vec<u8>) {
    let (client, server) = duplex(FRAGMENT_CAPACITY);
    tokio::time::timeout(EXCHANGE_TIMEOUT, async {
        tokio::join!(respond(server, state), exchange(client, request)).1
    })
    .await
    .expect("the fragmented request exchange completes")
}

async fn exchange(stream: DuplexStream, request: &[u8]) -> (bool, Vec<u8>) {
    let (mut reader, mut writer) = split(stream);
    let sending = async {
        let request_written = writer.write_all(request).await.is_ok();
        let _ = writer.shutdown().await;
        request_written
    };
    let receiving = async {
        let mut response = Vec::new();
        reader.read_to_end(&mut response).await.unwrap();
        response
    };
    tokio::join!(sending, receiving)
}
