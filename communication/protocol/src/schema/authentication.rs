use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthenticationRequest<'a> {
    #[serde(borrow)]
    access_token: &'a str,
}

impl<'a> AuthenticationRequest<'a> {
    pub fn new(access_token: &'a str) -> Self {
        Self { access_token }
    }

    pub fn access_token(&self) -> &'a str {
        self.access_token
    }
}

impl fmt::Debug for AuthenticationRequest<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("AuthenticationRequest([REDACTED])")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AuthenticationRejection {
    InvalidCredentials,
    Unavailable,
    Required,
}
