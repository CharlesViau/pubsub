use crate::fixtures::SERVER_NAME;
use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair, KeyUsagePurpose,
    date_time_ymd,
};

pub fn a_tls_identity() -> TlsIdentityBuilder {
    TlsIdentityBuilder {
        certificate: CertificateParams::new(vec![SERVER_NAME.into()]).unwrap(),
        issuer: None,
    }
}

pub struct TlsIdentityBuilder {
    certificate: CertificateParams,
    issuer: Option<CertifiedIssuer<'static, KeyPair>>,
}

pub struct TlsIdentity {
    pub certificate_chain: Vec<u8>,
    pub private_key: Vec<u8>,
    pub trusted_certificates: Vec<u8>,
}

impl TlsIdentityBuilder {
    pub fn with_certificate_chain(mut self) -> Self {
        let mut issuer = CertificateParams::new(Vec::<String>::new()).unwrap();
        issuer.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        issuer.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        issuer
            .distinguished_name
            .push(DnType::CommonName, "Fixture root authority");
        self.issuer =
            Some(CertifiedIssuer::self_signed(issuer, KeyPair::generate().unwrap()).unwrap());
        self
    }

    pub fn with_expired_certificate(mut self) -> Self {
        self.certificate.not_before = date_time_ymd(2000, 1, 1);
        self.certificate.not_after = date_time_ymd(2001, 1, 1);
        self
    }

    pub fn build(self) -> TlsIdentity {
        let key = KeyPair::generate().unwrap();
        match self.issuer {
            Some(issuer) => signed_identity(self.certificate, &key, &issuer),
            None => self_signed_identity(self.certificate, &key),
        }
    }
}

fn signed_identity(
    parameters: CertificateParams,
    key: &KeyPair,
    issuer: &CertifiedIssuer<'_, KeyPair>,
) -> TlsIdentity {
    let certificate = parameters.signed_by(key, issuer).unwrap();
    TlsIdentity {
        certificate_chain: [certificate.pem(), issuer.pem()].concat().into_bytes(),
        trusted_certificates: issuer.pem().into_bytes(),
        private_key: key.serialize_pem().into_bytes(),
    }
}

fn self_signed_identity(parameters: CertificateParams, key: &KeyPair) -> TlsIdentity {
    let certificate = parameters.self_signed(key).unwrap().pem().into_bytes();
    TlsIdentity {
        trusted_certificates: certificate.clone(),
        certificate_chain: certificate,
        private_key: key.serialize_pem().into_bytes(),
    }
}
