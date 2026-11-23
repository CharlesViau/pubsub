mod application;
mod domain;
mod infrastructure;

pub use application::{AuthenticationFuture, AuthenticationGateway};
pub use domain::{AuthenticatedIdentity, AuthenticationError};

#[cfg(feature = "oidc")]
pub use infrastructure::oidc::{OidcAuthenticationGateway, OidcConfig, OidcConfigurationError};
