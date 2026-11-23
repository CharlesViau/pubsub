use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const AUDIENCE: &str = "pubsub-broker";
pub const A_SUBJECT: &str = "player-account";
pub const KEY_ID: &str = "test-signing-key";
pub const ROTATED_KEY_ID: &str = "rotated-signing-key";
const TOKEN_LIFETIME: Duration = Duration::from_secs(3600);
const SHORT_TOKEN_LIFETIME: Duration = Duration::from_secs(900);

pub fn an_expiration_timestamp() -> u64 {
    timestamp() + SHORT_TOKEN_LIFETIME.as_secs()
}

pub fn an_oversized_token_with_an_unknown_key(issuer: &str, maximum_bytes: usize) -> String {
    TokenBuilder::new(issuer)
        .with_key_id("unpublished-signing-key")
        .with_claim("padding", "x".repeat(maximum_bytes + 1))
        .build()
}

pub fn invalid_access_tokens(issuer: &str) -> [(&'static str, String); 10] {
    let token = || TokenBuilder::new(issuer);
    [
        (
            "wrong issuer",
            token()
                .with_claim("iss", "https://another-issuer.example")
                .build(),
        ),
        (
            "wrong audience",
            token().with_claim("aud", "another-service").build(),
        ),
        ("missing audience", token().without_claim("aud").build()),
        ("missing expiration", token().without_claim("exp").build()),
        ("empty subject", token().with_claim("sub", "").build()),
        ("missing subject", token().without_claim("sub").build()),
        ("identity token", token().with_claim("typ", "ID").build()),
        ("missing token type", token().without_claim("typ").build()),
        (
            "HMAC algorithm",
            token().with_algorithm(Algorithm::HS256).build(),
        ),
        (
            "missing signing key identifier",
            token().without_key_id().build(),
        ),
    ]
}

pub struct TokenBuilder {
    header: Header,
    claims: Value,
    rsa_signing_key: &'static [u8],
}

impl TokenBuilder {
    pub fn new(issuer: &str) -> Self {
        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some(KEY_ID.into());
        Self {
            header,
            rsa_signing_key: include_bytes!("signing-key.der"),
            claims: json!({
                "iss": issuer,
                "aud": AUDIENCE,
                "sub": A_SUBJECT,
                "exp": timestamp() + TOKEN_LIFETIME.as_secs(),
                "typ": "Bearer",
            }),
        }
    }

    pub fn with_claim(mut self, name: &str, value: impl Into<Value>) -> Self {
        self.claims[name] = value.into();
        self
    }

    pub fn without_claim(mut self, name: &str) -> Self {
        self.claims.as_object_mut().unwrap().remove(name);
        self
    }

    pub fn expired(self) -> Self {
        self.with_claim("exp", timestamp() - TOKEN_LIFETIME.as_secs())
    }

    pub fn not_yet_valid(self) -> Self {
        self.with_claim("nbf", timestamp() + TOKEN_LIFETIME.as_secs())
    }

    pub fn with_key_id(mut self, key_id: &str) -> Self {
        self.header.kid = Some(key_id.into());
        self
    }

    pub fn with_rotated_signing_key(mut self) -> Self {
        self.rsa_signing_key = include_bytes!("rotated-signing-key.der");
        self.header.kid = Some(ROTATED_KEY_ID.into());
        self
    }

    pub fn without_key_id(mut self) -> Self {
        self.header.kid = None;
        self
    }

    pub fn with_algorithm(mut self, algorithm: Algorithm) -> Self {
        self.header.alg = algorithm;
        self
    }

    pub fn with_header_type(mut self, token_type: &str) -> Self {
        self.header.typ = Some(token_type.into());
        self
    }

    pub fn build(self) -> String {
        let key = if self.header.alg == Algorithm::HS256 {
            EncodingKey::from_secret(b"a-test-only-hmac-signing-key").unwrap()
        } else {
            EncodingKey::from_rsa_der(self.rsa_signing_key)
        };
        encode(&self.header, &self.claims, &key).unwrap()
    }
}

fn timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}
