#[path = "../../fixtures/commands/docker.rs"]
mod command;
mod container;
mod keycloak;
mod pubsub;
mod realm;

pub use keycloak::KeycloakServer;
pub use pubsub::{A_PAYLOAD, A_TOPIC, TestBroker};
pub use realm::AUDIENCE;

pub type Error = Box<dyn std::error::Error + Send + Sync>;
