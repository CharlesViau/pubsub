use super::TlsConfigError;
use quinn::rustls::RootCertStore;
use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use quinn::rustls::server::ParsedCertificate;

pub(super) fn parse_certificate_chain(
    input: &[u8],
) -> Result<Vec<CertificateDer<'static>>, TlsConfigError> {
    let certificates =
        parse_certificates(input).map_err(|_| TlsConfigError::InvalidCertificateChain)?;
    if certificates.is_empty() {
        return Err(TlsConfigError::EmptyCertificateChain);
    }
    Ok(certificates)
}

pub(super) fn parse_private_key(input: &[u8]) -> Result<PrivateKeyDer<'static>, TlsConfigError> {
    let mut keys = PrivateKeyDer::pem_slice_iter(input);
    let key = keys
        .next()
        .ok_or(TlsConfigError::MissingPrivateKey)?
        .map_err(|_| TlsConfigError::InvalidPrivateKey)?;
    if let Some(additional_key) = keys.next() {
        additional_key.map_err(|_| TlsConfigError::InvalidPrivateKey)?;
        return Err(TlsConfigError::MultiplePrivateKeys);
    }
    Ok(key)
}

pub(super) fn parse_trust_roots(input: &[u8]) -> Result<RootCertStore, TlsConfigError> {
    let certificates = parse_certificates(input).map_err(|_| TlsConfigError::InvalidTrustRoots)?;
    if certificates.is_empty() {
        return Err(TlsConfigError::EmptyTrustRoots);
    }
    let mut roots = RootCertStore::empty();
    for certificate in certificates {
        roots
            .add(certificate)
            .map_err(|_| TlsConfigError::InvalidTrustRoots)?;
    }
    Ok(roots)
}

fn parse_certificates(input: &[u8]) -> Result<Vec<CertificateDer<'static>>, ()> {
    let certificates = CertificateDer::pem_slice_iter(input)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| ())?;
    for certificate in &certificates {
        ParsedCertificate::try_from(certificate).map_err(|_| ())?;
    }
    Ok(certificates)
}
