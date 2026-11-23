use std::time::SystemTime;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedIdentity {
    issuer: String,
    subject: String,
    expires_at: SystemTime,
}

impl AuthenticatedIdentity {
    pub fn new(
        issuer: impl Into<String>,
        subject: impl Into<String>,
        expires_at: SystemTime,
    ) -> Result<Self, AuthenticationError> {
        let issuer = issuer.into();
        let subject = subject.into();
        if issuer.trim().is_empty() || subject.trim().is_empty() {
            return Err(AuthenticationError::InvalidToken);
        }
        Ok(Self {
            issuer,
            subject,
            expires_at,
        })
    }

    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    pub fn subject(&self) -> &str {
        &self.subject
    }

    pub fn expires_at(&self) -> SystemTime {
        self.expires_at
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AuthenticationError {
    #[error("the access token is invalid")]
    InvalidToken,
    #[error("the access token has expired")]
    ExpiredToken,
    #[error("the access token is not yet valid")]
    NotYetValid,
    #[error("the access token signing key is unknown")]
    UnknownSigningKey,
    #[error("the access token exceeds the configured size limit")]
    TokenTooLarge,
    #[error("authentication is temporarily unavailable")]
    Unavailable,
}
