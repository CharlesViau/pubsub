use super::{ExchangeGuard, RequestChannel, RequestExchangeError};
use crate::{MessageEncodeError, MessageError, PublishRejection, Reliability, TopicId};
use protocol::{Packet, ProtocolError, Publish, ReplyKind, ReplyOutcome, RequestId};

/// Publications sent to the relay as one group, without waiting for the
/// reply to one before writing the next. A group is encoded in full before
/// any of it is sent, so its size also bounds the memory a batch takes.
const PIPELINED_PUBLICATIONS: usize = 64;

impl RequestChannel {
    /// Reliably publishes several messages without waiting for each
    /// acknowledgement before sending the next.
    ///
    /// A single publication costs one round trip to the relay; a batch costs
    /// one round trip per group of publications, which is what lets a game
    /// server publish a whole tick of reliable messages at once. The relay
    /// handles them in order and the outcomes are returned in the same order.
    /// A rejected publication does not stop the ones after it.
    pub async fn publish_batch(
        &mut self,
        publications: &[(TopicId, &[u8])],
    ) -> Result<Vec<Result<(), PublishRejection>>, RequestExchangeError> {
        let mut outcomes = Vec::with_capacity(publications.len());
        for group in publications.chunks(PIPELINED_PUBLICATIONS) {
            self.connection.ensure_open()?;
            let first_request = self.prepare_group(group)?;
            let timeout = self.timeout;
            let exchange = self.exchange_group(first_request, group.len(), &mut outcomes);
            tokio::time::timeout(timeout, exchange)
                .await
                .map_err(|_| RequestExchangeError::TimedOut)??;
        }
        Ok(outcomes)
    }

    /// Encodes the whole group into the buffer, or nothing if one fails.
    fn prepare_group(&mut self, group: &[(TopicId, &[u8])]) -> Result<u64, RequestExchangeError> {
        let first_request = self
            .next_request_id
            .ok_or(RequestExchangeError::RequestIdsExhausted)?;
        let after_group = first_request
            .checked_add(group.len() as u64)
            .ok_or(RequestExchangeError::RequestIdsExhausted)?;
        self.buffer.clear();
        for (offset, &(topic_id, payload)) in group.iter().enumerate() {
            let request = Packet::Publish(Publish {
                topic_id,
                reliability: Reliability::Reliable,
                payload,
            });
            let request_id = RequestId(first_request + offset as u64);
            if let Err(error) = self
                .protocol
                .encode_request(request_id, request, &mut self.buffer)
            {
                self.buffer.clear();
                return Err(MessageEncodeError::from(error).into());
            }
        }
        self.next_request_id = Some(after_group);
        Ok(first_request)
    }

    async fn exchange_group(
        &mut self,
        first_request: u64,
        requests: usize,
        outcomes: &mut Vec<Result<(), PublishRejection>>,
    ) -> Result<(), RequestExchangeError> {
        let mut guard = ExchangeGuard::new(&self.connection);
        let protocol = &self.protocol;
        // The replies are read while the group is still being written: the
        // relay answers each publication as it reads it, and would stop
        // reading if nobody collected its replies.
        self.stream
            .exchange(&self.buffer, async |replies| {
                for offset in 0..requests as u64 {
                    let bytes = replies.read().await?.ok_or(RequestExchangeError::Closed)?;
                    let reply = protocol
                        .decode_reply(
                            bytes,
                            RequestId(first_request + offset),
                            ReplyKind::Publication,
                        )
                        .map_err(MessageError::from)?;
                    outcomes.push(match reply {
                        ReplyOutcome::Accepted => Ok(()),
                        ReplyOutcome::PublishRejected(reason) => Err(reason),
                        ReplyOutcome::AuthenticationRejected(reason) => {
                            return Err(RequestExchangeError::AuthenticationRejected(reason));
                        }
                        _ => {
                            return Err(MessageError::from(ProtocolError::UnexpectedPacket).into());
                        }
                    });
                }
                Ok(())
            })
            .await?;
        guard.complete();
        Ok(())
    }
}
