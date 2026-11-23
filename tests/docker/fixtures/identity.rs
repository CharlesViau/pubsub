use super::Error;
use communication::quic::ClientConfig;
use communication::quic::tls::client_config_with_identity_from_pem;
use std::path::Path;
use tempfile::TempDir;
use tls_fixtures::SelfSignedIdentity;

pub const SERVER_NAME: &str = "localhost";
pub const CERTIFICATE_FILE: &str = "server.pem";
pub const PRIVATE_KEY_FILE: &str = "server-key.pem";

pub struct Identity {
    directory: TempDir,
    certificate: String,
    private_key: String,
}

impl Identity {
    pub fn generate() -> Result<Self, Error> {
        let SelfSignedIdentity {
            certificate,
            private_key,
        } = SelfSignedIdentity::generate(SERVER_NAME)?;
        let directory = tempfile::tempdir()?;
        std::fs::write(directory.path().join(CERTIFICATE_FILE), &certificate)?;
        std::fs::write(directory.path().join(PRIVATE_KEY_FILE), &private_key)?;
        #[cfg(unix)]
        make_container_readable(directory.path())?;
        Ok(Self {
            directory,
            certificate,
            private_key,
        })
    }

    pub fn directory(&self) -> &Path {
        self.directory.path()
    }

    pub fn client_config(&self) -> Result<ClientConfig, Error> {
        Ok(client_config_with_identity_from_pem(
            self.certificate.as_bytes(),
            self.certificate.as_bytes(),
            self.private_key.as_bytes(),
        )?)
    }
}

#[cfg(unix)]
fn make_container_readable(directory: &Path) -> std::io::Result<()> {
    use std::fs::Permissions;
    use std::os::unix::fs::PermissionsExt;

    std::fs::set_permissions(directory, Permissions::from_mode(0o755))?;
    for name in [CERTIFICATE_FILE, PRIVATE_KEY_FILE] {
        std::fs::set_permissions(directory.join(name), Permissions::from_mode(0o444))?;
    }
    Ok(())
}
