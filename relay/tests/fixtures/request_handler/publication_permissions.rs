use super::{BrokerRequestProcessor, request_processor};
use super::{a_request_id, a_response_buffer};
use crate::fixtures::broker_task::support::admit;
use crate::fixtures::client::a_client_id;
use crate::fixtures::publication_permissions::{SERVICE, a_controlled_broker, grant_player};
use crate::fixtures::topic::{a_topic_id, capacity_for_one_message};
use crate::request_handler::HandleRequestError;
use broker::commands::Subscribe;
use broker::{Broker, BrokerTask, TokioCommandInbox, channel};
use protocol::{Frame, FrameCodec, Packet, PublicationPermission};
use std::future::{Future, poll_fn};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(5);

pub type PermissionExchangeOutcome = (Result<Option<usize>, HandleRequestError>, Vec<u8>);

pub fn a_permission_exchange() -> PermissionExchangeBuilder {
    PermissionExchangeBuilder {
        broker: a_controlled_broker().build(),
        full_command_queue: false,
    }
}

pub struct PermissionExchangeBuilder {
    broker: Broker,
    full_command_queue: bool,
}

impl PermissionExchangeBuilder {
    pub fn with_granted_publication(mut self) -> Self {
        grant_player(&mut self.broker);
        self
    }

    pub fn with_full_command_queue(mut self) -> Self {
        self.full_command_queue = true;
        self
    }

    pub fn build(self) -> PermissionExchange {
        let capacity = NonZeroUsize::new(capacity_for_one_message()).unwrap();
        let (handle, inbox) = channel(capacity);
        if self.full_command_queue {
            drop(admit(
                &handle,
                Subscribe {
                    client_id: a_client_id(),
                    topic_id: a_topic_id(),
                },
            ));
        }
        PermissionExchange {
            handler: request_processor(handle, SERVICE),
            task: Some(BrokerTask::new(self.broker, inbox)),
        }
    }
}

pub struct PermissionExchange {
    handler: BrokerRequestProcessor,
    task: Option<BrokerTask<TokioCommandInbox>>,
}

impl PermissionExchange {
    pub async fn handle(&self, packet: Packet<'static>) -> PermissionExchangeOutcome {
        let input = encoded_frame(packet);
        let mut output = a_response_buffer();
        let result = within_timeout(self.handler.handle_next(&input, &mut output)).await;
        (
            result.map(|handled| handled.map(|request| request.consumed)),
            output,
        )
    }

    pub fn close_broker(&mut self) {
        drop(self.task.take());
    }

    pub async fn lose_reply(&mut self, packet: Packet<'static>) -> PermissionExchangeOutcome {
        let input = encoded_frame(packet);
        let mut output = a_response_buffer();
        let result = {
            let mut request = pin!(self.handler.handle_next(&input, &mut output));
            let pending =
                poll_fn(|context| Poll::Ready(request.as_mut().poll(context).is_pending())).await;
            assert!(pending, "the paused actor has not replied");
            drop(self.task.take());
            within_timeout(request).await
        };
        (
            result.map(|handled| handled.map(|request| request.consumed)),
            output,
        )
    }

    pub async fn finish(self) -> Broker {
        drop(self.handler);
        within_timeout(self.task.expect("the actor is still available").run()).await
    }
}

pub fn a_grant_request() -> Packet<'static> {
    Packet::GrantPublication(a_permission())
}

pub fn a_revocation_request() -> Packet<'static> {
    Packet::RevokePublication(a_permission())
}

pub fn a_permission_reply(
    request: Packet<'static>,
    response: Packet<'static>,
) -> PermissionExchangeOutcome {
    let consumed = encoded_frame(request).len();
    let mut output = a_response_buffer();
    output.extend_from_slice(&encoded_frame(response));
    (Ok(Some(consumed)), output)
}

fn a_permission() -> PublicationPermission {
    PublicationPermission {
        client_id: protocol::ClientId(a_client_id().0),
        topic_id: protocol::TopicId(a_topic_id().0),
    }
}

fn encoded_frame(packet: Packet<'static>) -> Vec<u8> {
    let mut bytes = Vec::new();
    FrameCodec::default()
        .encode_into(
            Frame {
                request_id: a_request_id(),
                packet,
            },
            &mut bytes,
        )
        .unwrap();
    bytes
}

async fn within_timeout<T>(operation: impl Future<Output = T>) -> T {
    tokio::time::timeout(EXCHANGE_TIMEOUT, operation)
        .await
        .expect("the permission exchange timed out")
}
