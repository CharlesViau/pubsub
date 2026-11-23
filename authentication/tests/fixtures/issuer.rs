mod exchange;
mod gate;
mod response;

pub use gate::{
    KeyResponseGate, blocked_refresh_configuration, poll_pending, within_refresh_timeout,
};

use super::token::{KEY_ID, TokenBuilder};
use response::Response;
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::RwLock;
use tokio::task::JoinHandle;

const MAX_REQUEST_BYTES: usize = 8192;
const HEADER_TERMINATOR: &[u8] = b"\r\n\r\n";
const KEY_QUERY: &str = "tenant=game%2Feurope&version=2";
const DISCOVERY_TARGET: &str = "/.well-known/openid-configuration";
const OVERSIZED_DOCUMENT_PADDING_BYTES: usize = 1024 * 1024;

pub struct TestIssuer {
    url: String,
    state: Arc<State>,
    server: JoinHandle<()>,
}

struct State {
    keys: RwLock<Value>,
    keys_uri: RwLock<String>,
    keys_target: RwLock<String>,
    discovery_issuer: RwLock<String>,
    key_requests: AtomicUsize,
    available: AtomicBool,
    key_response: RwLock<Response>,
    key_response_gate: RwLock<Option<KeyResponseGate>>,
}

impl TestIssuer {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let state = Arc::new(State {
            keys: RwLock::new(signing_keys()),
            keys_uri: RwLock::new(format!("{url}/jwks")),
            keys_target: RwLock::new("/jwks".into()),
            discovery_issuer: RwLock::new(url.clone()),
            key_requests: AtomicUsize::new(0),
            available: AtomicBool::new(true),
            key_response: RwLock::new(Response::default()),
            key_response_gate: RwLock::new(None),
        });
        let serving = state.clone();
        let server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                respond(stream, &serving).await;
            }
        });
        Self { url, state, server }
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn token(&self) -> TokenBuilder {
        TokenBuilder::new(&self.url)
    }

    pub async fn rotate_signing_key(&self) {
        let keys = serde_json::from_str(include_str!("rotated-jwks.json")).unwrap();
        self.set_keys(keys).await;
    }

    pub async fn set_keys(&self, keys: Value) {
        *self.state.keys.write().await = keys;
    }

    pub async fn exceed_key_document_limit(&self) {
        let mut keys = signing_keys();
        keys["padding"] = "x".repeat(OVERSIZED_DOCUMENT_PADDING_BYTES).into();
        self.set_keys(keys).await;
    }

    pub async fn send_chunked_keys(&self) {
        *self.state.key_response.write().await = Response::Chunked;
    }

    pub async fn block_next_key_response(&self) -> KeyResponseGate {
        let gate = KeyResponseGate::new();
        *self.state.key_response_gate.write().await = Some(gate.clone());
        gate
    }

    pub async fn redirect_key_requests_to(&self, target: &TestIssuer) {
        *self.state.key_response.write().await = Response::Redirect(format!("{}/jwks", target.url));
    }

    pub async fn change_discovery_issuer(&self, issuer: &str) {
        *self.state.discovery_issuer.write().await = issuer.into();
    }

    pub async fn require_key_query(&self) {
        let target = format!("/jwks?{KEY_QUERY}");
        *self.state.keys_uri.write().await = format!("{}{target}", self.url);
        *self.state.keys_target.write().await = target;
    }

    pub async fn change_keys_uri(&self, uri: impl Into<String>) {
        *self.state.keys_uri.write().await = uri.into();
    }

    pub fn issuer_with_query(&self) -> String {
        format!("{}?{KEY_QUERY}", self.url)
    }

    pub fn keys_uri_with_userinfo(&self) -> String {
        format!(
            "{}/jwks",
            self.url.replacen("http://", "http://fixture:password@", 1)
        )
    }

    pub fn keys_uri_with_fragment(&self) -> String {
        format!("{}/jwks#signing-keys", self.url)
    }

    pub fn keys_uri_with_nonloopback_http(&self) -> String {
        format!("{}/jwks", self.issuer_with_nonloopback_http())
    }

    pub fn issuer_with_nonloopback_http(&self) -> String {
        self.url.replacen("127.0.0.1", "0.0.0.0", 1)
    }

    pub fn key_requests(&self) -> usize {
        self.state.key_requests.load(Ordering::SeqCst)
    }

    pub async fn respond_to_fragmented_request(&self, request: &[u8]) -> (bool, Vec<u8>) {
        exchange::send_fragmented_request(&self.state, request).await
    }

    pub fn fail_requests(&self) {
        self.state.available.store(false, Ordering::SeqCst);
    }
}

impl Drop for TestIssuer {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn respond(mut stream: impl AsyncRead + AsyncWrite + Unpin, state: &State) {
    let Some(request) = read_request_headers(&mut stream).await else {
        return;
    };
    let target = request.split_whitespace().nth(1).unwrap_or_default();
    let is_key_request = target == *state.keys_target.read().await;
    if is_key_request {
        state.key_requests.fetch_add(1, Ordering::SeqCst);
        let gate = state.key_response_gate.write().await.take();
        if let Some(gate) = gate {
            gate.wait_for_release().await;
        }
    }
    let (status, body) = response_body(state, target, is_key_request).await;
    let response = if is_key_request {
        state.key_response.read().await.clone()
    } else {
        Response::default()
    };
    response.write(&mut stream, status, &body).await;
}

async fn read_request_headers(stream: &mut (impl AsyncRead + Unpin)) -> Option<String> {
    let mut buffer = [0_u8; MAX_REQUEST_BYTES];
    let mut length = 0;
    loop {
        let received = stream.read(&mut buffer[length..]).await.ok()?;
        if received == 0 {
            return None;
        }
        let search_start = length.saturating_sub(HEADER_TERMINATOR.len() - 1);
        length += received;
        if let Some(offset) = buffer[search_start..length]
            .windows(HEADER_TERMINATOR.len())
            .position(|bytes| bytes == HEADER_TERMINATOR)
        {
            return String::from_utf8(buffer[..search_start + offset].to_vec()).ok();
        }
        if length == buffer.len() {
            return None;
        }
    }
}

async fn response_body(state: &State, target: &str, keys: bool) -> (&'static str, String) {
    if !state.available.load(Ordering::SeqCst) {
        return ("503 Unavailable", "{}".into());
    }
    if keys {
        return ("200 OK", state.keys.read().await.to_string());
    }
    if target == DISCOVERY_TARGET {
        let body = json!({
            "issuer": *state.discovery_issuer.read().await,
            "jwks_uri": *state.keys_uri.read().await,
        });
        return ("200 OK", body.to_string());
    }
    ("404 Not Found", "{}".into())
}

pub fn signing_keys() -> Value {
    let mut keys: Value = serde_json::from_str(include_str!("jwks.json")).unwrap();
    keys["keys"][0]["kid"] = KEY_ID.into();
    keys
}
