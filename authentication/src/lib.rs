//! Who a client is and how that is established, without saying which
//! identity provider does it. Kept free of heavy dependencies so that every
//! crate that only needs an identity compiles quickly; the OpenID Connect
//! adapter lives in its own crate, `oidc`.

mod application;
mod domain;

pub use application::{AuthenticationFuture, AuthenticationGateway};
pub use domain::{AuthenticatedIdentity, AuthenticationError};
