use crate::domain::broker::Broker;
use crate::domain::broker::error::TopicLookupError;
use crate::domain::relay::Relay;
use crate::domain::topic::TopicId;

pub fn dispatch_next_topic_message(
    broker: &mut Broker,
    relay: &mut Relay,
    topic_id: TopicId,
) -> Result<bool, TopicLookupError> {
    let Some(dispatch) = broker.take_next_dispatch(topic_id)? else {
        return Ok(false);
    };

    relay.queue_for_connected_recipients(dispatch);
    Ok(true)
}
