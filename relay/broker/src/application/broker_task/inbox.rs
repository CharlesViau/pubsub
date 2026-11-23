use crate::Broker;
use std::future::Future;

pub trait ExecutableCommand: Send {
    fn execute(self: Box<Self>, broker: &mut Broker);
}

pub trait CommandInbox: Send {
    fn receive(&mut self) -> impl Future<Output = Option<Box<dyn ExecutableCommand>>> + Send;
}
