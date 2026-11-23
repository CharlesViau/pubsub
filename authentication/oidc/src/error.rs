#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OidcConfigurationError {
    #[error("the authentication endpoint must use HTTPS, or explicitly permitted loopback HTTP")]
    InvalidEndpoint,
    #[error("the authentication audience must not be empty")]
    EmptyAudience,
    #[error("the authentication limits are invalid")]
    InvalidLimits,
    #[error("the authentication provider is unavailable")]
    ProviderUnavailable,
    #[error("the authentication provider returned invalid discovery metadata")]
    InvalidDiscovery,
    #[error("the authentication provider returned invalid signing keys")]
    InvalidSigningKeys,
    #[error("the JWT cryptographic provider is not configured")]
    CryptographyUnavailable,
}
