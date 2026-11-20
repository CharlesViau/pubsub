use pubsub::domain::client::{Client, ClientId};

pub fn a_client_id() -> ClientId {
    ClientId(1)
}

pub fn another_client_id() -> ClientId {
    ClientId(2)
}

pub fn a_client() -> Client {
    Client::new(a_client_id())
}
