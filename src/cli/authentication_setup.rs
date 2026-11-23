use super::ServerError;
use authentication::AuthenticationGateway;
use oidc::{OidcAuthenticationGateway, OidcConfig};
use std::sync::Arc;

pub(super) async fn create_gateway(
    config: Option<OidcConfig>,
) -> Result<Option<Arc<dyn AuthenticationGateway>>, ServerError> {
    let Some(config) = config else {
        return Ok(None);
    };
    let gateway = OidcAuthenticationGateway::discover(config).await?;
    Ok(Some(Arc::new(gateway)))
}
