pub mod command;
mod inbox;

use crate::Broker;
pub use command::BrokerCommand;
pub use inbox::{CommandInbox, ExecutableCommand};

pub struct BrokerTask<I> {
    broker: Broker,
    inbox: I,
}

impl<I: CommandInbox> BrokerTask<I> {
    pub fn new(broker: Broker, inbox: I) -> Self {
        Self { broker, inbox }
    }

    pub async fn run(mut self) -> Broker {
        while let Some(command) = self.inbox.receive().await {
            command.execute(&mut self.broker);
        }
        self.broker
    }
}
