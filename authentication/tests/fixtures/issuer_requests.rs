use serde_json::Value;

const EXPECTED_REQUEST_LIMIT: usize = 8192;
const KEY_REQUEST: &[u8] = b"GET /jwks HTTP/1.1\r\n\r\n";
const INCOMPLETE_KEY_REQUEST: &[u8] = b"GET /jwks HTTP/1.1\r";
const INCOMPLETE_HEADERS: &[u8] = b"GET /jwks HTTP/1.1\r\nHost: localhost\r\n";

pub fn a_key_request() -> &'static [u8] {
    KEY_REQUEST
}

pub fn an_incomplete_key_request() -> &'static [u8] {
    INCOMPLETE_KEY_REQUEST
}

pub fn an_incomplete_header_block() -> &'static [u8] {
    INCOMPLETE_HEADERS
}

pub fn an_oversized_request_line() -> Vec<u8> {
    let mut request = b"GET /jwks?".to_vec();
    request.resize(EXPECTED_REQUEST_LIMIT, b'x');
    request.extend_from_slice(b" HTTP/1.1\r\n\r\n");
    request
}

pub fn successful_json_response(response: &[u8]) -> Option<Value> {
    let response = std::str::from_utf8(response).ok()?;
    let (headers, body) = response.split_once("\r\n\r\n")?;
    headers.starts_with("HTTP/1.1 200 OK\r\n").then_some(())?;
    serde_json::from_str(body).ok()
}
