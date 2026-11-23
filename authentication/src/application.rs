use crate::domain::{AuthenticatedIdentity, AuthenticationError};
use std::future::Future;
use std::pin::Pin;

pub type AuthenticationFuture<'a> =
    Pin<Box<dyn Future<Output = Result<AuthenticatedIdentity, AuthenticationError>> + Send + 'a>>;

pub trait AuthenticationGateway: Send + Sync {
    fn authenticate<'a>(&'a self, access_token: &'a str) -> AuthenticationFuture<'a>;
}
