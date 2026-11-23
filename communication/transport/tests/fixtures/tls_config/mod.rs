mod authentication;
mod client_configuration;
mod exchange;
mod identity;

pub use authentication::*;
pub use exchange::*;
pub use identity::*;

pub const EXPECTED_APPLICATION_PROTOCOL: &[u8] = b"transport-test/1";
pub const UNMATCHED_SERVER_NAME: &str = "another.example";
pub const PRIVATE_KEY_CANARY: &str = "fixture-private-key-canary";

pub fn invalid_certificate_pem_cases() -> [&'static [u8]; 2] {
    [
        malformed_certificate_pem(),
        a_pem_certificate_with_invalid_der(),
    ]
}

pub fn malformed_certificate_pem() -> &'static [u8] {
    b"-----BEGIN CERTIFICATE-----\ninvalid base64!\n-----END CERTIFICATE-----\n"
}

pub fn a_pem_certificate_with_invalid_der() -> &'static [u8] {
    b"-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n"
}

pub fn invalid_private_key_pem_cases() -> [&'static [u8]; 2] {
    [
        malformed_private_key_pem(),
        b"-----BEGIN PRIVATE KEY-----\nAA==\n-----END PRIVATE KEY-----\n",
    ]
}

pub fn malformed_private_key_pem() -> &'static [u8] {
    b"-----BEGIN PRIVATE KEY-----\ninvalid base64!\n-----END PRIVATE KEY-----\n"
}

pub fn a_private_key_with_an_invalid_secret_header() -> Vec<u8> {
    format!("-----BEGIN PRIVATE KEY {PRIVATE_KEY_CANARY}").into_bytes()
}
