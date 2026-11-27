mod client;
mod error;
mod pem;
mod server;

pub use client::{client_config_from_pem, client_config_with_identity_from_pem};
pub use error::TlsConfigError;
pub use server::{server_config_from_pem, server_config_with_optional_client_auth_from_pem};

pub fn peer_has_certificate(connection: &quinn::Connection) -> bool {
    connection
        .peer_identity()
        .and_then(|identity| {
            identity
                .downcast::<Vec<quinn::rustls::pki_types::CertificateDer<'static>>>()
                .ok()
        })
        .is_some_and(|certificates| !certificates.is_empty())
}
