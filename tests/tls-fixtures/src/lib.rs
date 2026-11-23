pub struct SelfSignedIdentity {
    pub certificate: String,
    pub private_key: String,
}

impl SelfSignedIdentity {
    pub fn generate(server_name: &str) -> Result<Self, rcgen::Error> {
        let identity = rcgen::generate_simple_self_signed(vec![server_name.into()])?;
        Ok(Self {
            certificate: identity.cert.pem(),
            private_key: identity.signing_key.serialize_pem(),
        })
    }
}
