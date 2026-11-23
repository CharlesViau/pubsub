#[path = "control.rs"]
pub(crate) mod control;
#[path = "observation.rs"]
mod observation;
#[path = "process.rs"]
mod process;
#[path = "settings.rs"]
pub(crate) mod settings;
#[path = "tls.rs"]
mod tls;

pub(crate) use observation::TrafficObservation;
pub(crate) use process::ServerProcess;
pub(crate) use tls::{Identity, SERVER_NAME};

use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

pub(crate) type Error = Box<dyn std::error::Error + Send + Sync>;
pub(crate) const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) fn loopback_address() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 0))
}
