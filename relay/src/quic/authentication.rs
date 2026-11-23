use super::{ClientError, RequestTimeouts};
use authentication::{AuthenticatedIdentity, AuthenticationError, AuthenticationGateway};
use communication::quic::{self, IncomingRequests};
use communication::{AuthenticationRejection, Credentials};
use std::time::SystemTime;
use tokio::time::{Instant, timeout_at};

#[expect(
    clippy::large_enum_variant,
    reason = "Keep admission inline without allocating for each player connection"
)]
pub(super) enum ConnectionAdmission {
    VerifiedService,
    AuthenticatedPlayer(PlayerAdmission),
}

pub(super) struct PlayerAdmission {
    pub identity: AuthenticatedIdentity,
    pub requests: IncomingRequests,
    pub deadline: Instant,
}

impl PlayerAdmission {
    pub fn expiration_deadline(&self) -> Result<Instant, ClientError> {
        let remaining = self
            .identity
            .expires_at()
            .duration_since(SystemTime::now())
            .map_err(|_| ClientError::AuthenticationExpired)?;
        Instant::now()
            .checked_add(remaining)
            .ok_or(ClientError::AuthenticationFailed)
    }

    pub async fn confirm(&mut self, client_id: broker::ClientId) -> Result<(), ClientError> {
        self.requests
            .accept_authentication(communication::ClientId(client_id.0))
            .await
            .map_err(ClientError::from)
    }
}

pub(super) async fn authenticate_connection(
    connection: &quic::QuicConnection,
    gateway: Option<&dyn AuthenticationGateway>,
    timeouts: RequestTimeouts,
) -> Result<ConnectionAdmission, ClientError> {
    if connection.peer_has_certificate() {
        return Ok(ConnectionAdmission::VerifiedService);
    }
    authenticate_player(connection, gateway, timeouts)
        .await
        .map(ConnectionAdmission::AuthenticatedPlayer)
}

async fn authenticate_player(
    connection: &quic::QuicConnection,
    gateway: Option<&dyn AuthenticationGateway>,
    timeouts: RequestTimeouts,
) -> Result<PlayerAdmission, ClientError> {
    let deadline = Instant::now() + timeouts.first_request;
    let mut requests = connection.accept_requests(deadline).await?;
    let attempt = requests.receive_authentication().await?;
    let result = tokio::select! {
        biased;
        error = connection.closed() => return Err(error.into()),
        result = timeout_at(deadline, verify_credentials(gateway, attempt)) => {
            result.map_err(|_| ClientError::FirstRequestTimedOut)?
        }
    };
    match result {
        Ok(identity) => Ok(PlayerAdmission {
            identity,
            requests,
            deadline,
        }),
        Err(rejection) => {
            timeout_at(deadline, requests.reject_authentication(rejection))
                .await
                .map_err(|_| ClientError::FirstRequestTimedOut)??;
            requests.finish_rejection().await;
            Err(ClientError::AuthenticationFailed)
        }
    }
}

async fn verify_credentials(
    gateway: Option<&dyn AuthenticationGateway>,
    request: Result<Credentials<'_>, AuthenticationRejection>,
) -> Result<AuthenticatedIdentity, AuthenticationRejection> {
    let request = request?;
    let gateway = gateway.ok_or(AuthenticationRejection::Unavailable)?;
    let identity = gateway
        .authenticate(request.access_token())
        .await
        .map_err(rejection)?;
    if identity.expires_at() <= SystemTime::now() {
        return Err(AuthenticationRejection::InvalidCredentials);
    }
    Ok(identity)
}

fn rejection(error: AuthenticationError) -> AuthenticationRejection {
    match error {
        AuthenticationError::Unavailable => AuthenticationRejection::Unavailable,
        _ => AuthenticationRejection::InvalidCredentials,
    }
}
