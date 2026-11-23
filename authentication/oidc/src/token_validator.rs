use super::OidcConfig;
use authentication::{AuthenticatedIdentity, AuthenticationError};
use jsonwebtoken::errors::ErrorKind;
use jsonwebtoken::{Algorithm, DecodingKey, Header, Validation, decode, decode_header};
use serde::Deserialize;
use std::time::{Duration, SystemTime};

pub(super) struct TokenValidator {
    validation: Validation,
    max_token_bytes: usize,
}

#[derive(Deserialize)]
struct Claims {
    iss: String,
    sub: String,
    exp: u64,
    typ: Option<String>,
}

impl TokenValidator {
    pub(super) fn new(config: &OidcConfig) -> Self {
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_issuer(&[&config.issuer]);
        validation.set_audience(&[&config.audience]);
        validation.set_required_spec_claims(&["iss", "aud", "sub", "exp"]);
        validation.validate_nbf = true;
        validation.leeway = 0;
        Self {
            validation,
            max_token_bytes: config.max_token_bytes,
        }
    }

    pub(super) fn signing_key_id(&self, access_token: &str) -> Result<String, AuthenticationError> {
        if access_token.len() > self.max_token_bytes {
            return Err(AuthenticationError::TokenTooLarge);
        }
        let header = decode_header(access_token).map_err(|_| AuthenticationError::InvalidToken)?;
        if header.alg != Algorithm::RS256 {
            return Err(AuthenticationError::InvalidToken);
        }
        header
            .kid
            .filter(|key_id| !key_id.is_empty())
            .ok_or(AuthenticationError::InvalidToken)
    }

    pub(super) fn verify(
        &self,
        access_token: &str,
        key: &DecodingKey,
    ) -> Result<AuthenticatedIdentity, AuthenticationError> {
        let token =
            decode::<Claims>(access_token, key, &self.validation).map_err(authentication_error)?;
        if !is_access_token(&token.header, &token.claims) {
            return Err(AuthenticationError::InvalidToken);
        }
        let expires_at = SystemTime::UNIX_EPOCH
            .checked_add(Duration::from_secs(token.claims.exp))
            .ok_or(AuthenticationError::InvalidToken)?;
        if expires_at <= SystemTime::now() {
            return Err(AuthenticationError::ExpiredToken);
        }
        AuthenticatedIdentity::new(token.claims.iss, token.claims.sub, expires_at)
    }
}

fn is_access_token(header: &Header, claims: &Claims) -> bool {
    match header.typ.as_deref() {
        Some("JWT") => claims.typ.as_deref() == Some("Bearer"),
        Some("at+jwt" | "application/at+jwt") => {
            claims.typ.as_deref().is_none_or(|kind| kind == "Bearer")
        }
        _ => false,
    }
}

fn authentication_error(error: jsonwebtoken::errors::Error) -> AuthenticationError {
    match error.kind() {
        ErrorKind::ExpiredSignature => AuthenticationError::ExpiredToken,
        ErrorKind::ImmatureSignature => AuthenticationError::NotYetValid,
        _ => AuthenticationError::InvalidToken,
    }
}
