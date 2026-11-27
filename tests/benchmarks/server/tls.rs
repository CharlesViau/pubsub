use super::Error;
use communication::quic::tls::{
    client_config_with_identity_from_pem, server_config_with_optional_client_auth_from_pem,
};
use communication::quic::{ClientConfig, ServerConfig};
use std::path::PathBuf;
use tempfile::TempDir;
use tls_fixtures::SelfSignedIdentity;

pub const SERVER_NAME: &str = "localhost";

pub(crate) struct Identity {
    certificate: String,
    private_key: String,
}

impl Identity {
    pub fn generate() -> Result<Self, Error> {
        let identity = SelfSignedIdentity::generate(SERVER_NAME)?;
        Ok(Self {
            certificate: identity.certificate,
            private_key: identity.private_key,
        })
    }

    pub fn server_config(&self) -> Result<ServerConfig, Error> {
        Ok(server_config_with_optional_client_auth_from_pem(
            self.certificate.as_bytes(),
            self.private_key.as_bytes(),
            self.certificate.as_bytes(),
        )?)
    }

    pub fn client_config(&self) -> Result<ClientConfig, Error> {
        Ok(client_config_with_identity_from_pem(
            self.certificate.as_bytes(),
            self.certificate.as_bytes(),
            self.private_key.as_bytes(),
        )?)
    }

    pub(super) fn write_files(&self) -> Result<IdentityFiles, Error> {
        let directory = tempfile::tempdir()?;
        let certificate = directory.path().join("certificate.pem");
        let private_key = directory.path().join("private-key.pem");
        std::fs::write(&certificate, &self.certificate)?;
        std::fs::write(&private_key, &self.private_key)?;
        Ok(IdentityFiles {
            certificate,
            private_key,
            _directory: directory,
        })
    }
}

pub(super) struct IdentityFiles {
    pub certificate: PathBuf,
    pub private_key: PathBuf,
    _directory: TempDir,
}
