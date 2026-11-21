#[derive(Debug, thiserror::Error)]
pub enum TlsConfigError {
    #[error("the server certificate chain is empty")]
    EmptyCertificateChain,
    #[error("the server certificate chain contains invalid certificate data")]
    InvalidCertificateChain,
    #[error("no supported private key was found")]
    MissingPrivateKey,
    #[error("exactly one private key is required")]
    MultiplePrivateKeys,
    #[error("the private key contains invalid PEM data")]
    InvalidPrivateKey,
    #[error("at least one trusted certificate is required")]
    EmptyTrustRoots,
    #[error("the trusted certificates contain invalid certificate data")]
    InvalidTrustRoots,
    #[error("the server certificate and private key cannot be used together: {0}")]
    InvalidIdentity(#[source] quinn::rustls::Error),
    #[error("the TLS configuration is invalid: {0}")]
    InvalidConfiguration(#[source] quinn::rustls::Error),
    #[error("the TLS configuration does not support QUIC cryptography")]
    UnsupportedCryptography,
}
