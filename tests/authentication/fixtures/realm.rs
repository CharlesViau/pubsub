use super::Error;
use serde_json::{Value, json};
use std::io;
use std::path::Path;

pub const AUDIENCE: &str = "pubsub-broker";
pub(super) const REALM: &str = "pubsub-authentication-test";
pub(super) const CLIENT_ID: &str = "authentication-test-client";
const IMPORT_FILE: &str = "pubsub-authentication-test-realm.json";
const SECRET_LENGTH_BYTES: usize = 32;

pub(super) fn write_test_realm(directory: &Path) -> Result<String, Error> {
    let client_secret = random_secret()?;
    let realm_file = directory.join(IMPORT_FILE);
    std::fs::write(
        &realm_file,
        serde_json::to_vec(&test_realm(&client_secret))?,
    )?;
    #[cfg(unix)]
    make_import_readable(directory, &realm_file)?;
    Ok(client_secret)
}

fn random_secret() -> Result<String, Error> {
    let mut bytes = [0; SECRET_LENGTH_BYTES];
    getrandom::fill(&mut bytes)
        .map_err(|_| io::Error::other("could not generate the test client secret"))?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

#[cfg(unix)]
fn make_import_readable(directory: &Path, file: &Path) -> io::Result<()> {
    use std::fs::Permissions;
    use std::os::unix::fs::PermissionsExt;

    std::fs::set_permissions(directory, Permissions::from_mode(0o755))?;
    std::fs::set_permissions(file, Permissions::from_mode(0o444))
}

fn test_realm(client_secret: &str) -> Value {
    json!({
        "realm": REALM,
        "enabled": true,
        "sslRequired": "none",
        "clients": [test_client(client_secret)]
    })
}

fn test_client(client_secret: &str) -> Value {
    json!({
        "clientId": CLIENT_ID,
        "protocol": "openid-connect",
        "publicClient": false,
        "secret": client_secret,
        "serviceAccountsEnabled": true,
        "standardFlowEnabled": false,
        "directAccessGrantsEnabled": false,
        "protocolMappers": [{
            "name": "pubsub-audience",
            "protocol": "openid-connect",
            "protocolMapper": "oidc-audience-mapper",
            "config": {
                "included.custom.audience": AUDIENCE,
                "access.token.claim": "true",
                "id.token.claim": "false"
            }
        }]
    })
}
