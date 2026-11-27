use super::connection::{ConnectionExchange, ConnectionHost, a_connection_host};
use super::within_timeout;
use crate::quic::{ConnectionError, RequestExchangeError, ServeRequestsError};
use crate::{
    ClientId, MessageLimits, Publication, PublicationPermissionRejection, PublishRejection,
    RequestHandler, RequestProcessingError, RequestProcessor,
};
use protocol::{FrameCodec, RequestId, SubscriptionRejection, TopicId};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;

const REGISTERED_TOPIC: TopicId = TopicId(41);
const MISSING_TOPIC: TopicId = TopicId(42);
const REQUEST_TOPICS: [TopicId; 3] = [REGISTERED_TOPIC, MISSING_TOPIC, REGISTERED_TOPIC];
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
type ResponderError = Box<dyn std::error::Error + Send + Sync>;

pub async fn a_request_exchange() -> RequestExchange {
    let host = a_connection_host().build();
    let connections = host.connect().await;
    RequestExchange { host, connections }
}

pub fn expected_completed_exchange() -> CompletedExchange {
    CompletedExchange {
        outcomes: vec![
            Ok(()),
            Err(SubscriptionRejection::TopicNotRegistered),
            Ok(()),
        ],
        request_ids: vec![RequestId(1), RequestId(2), RequestId(3)],
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct CompletedExchange {
    outcomes: Vec<Result<(), SubscriptionRejection>>,
    request_ids: Vec<RequestId>,
}

pub struct RequestExchange {
    host: ConnectionHost,
    connections: ConnectionExchange,
}

impl RequestExchange {
    pub async fn accept_reject_accept(&self) -> CompletedExchange {
        let requesting = async {
            let mut requests = self
                .connections
                .client
                .open_requests(REQUEST_TIMEOUT)
                .await
                .unwrap();
            let mut outcomes = Vec::new();
            for topic in REQUEST_TOPICS {
                outcomes.push(subscription_outcome(requests.subscribe(topic).await));
            }
            self.connections
                .client
                .close_with_explanation(b"requests complete");
            outcomes
        };

        let (outcomes, request_ids) =
            within_timeout(async { tokio::join!(requesting, self.serve_observed_requests()) })
                .await;

        CompletedExchange {
            outcomes,
            request_ids,
        }
    }

    pub async fn cancel_an_observed_request(
        &self,
    ) -> (ConnectionError, Result<(), RequestExchangeError>) {
        let observed = Notify::new();
        let requesting = async {
            let mut requests = self
                .connections
                .client
                .open_requests(REQUEST_TIMEOUT)
                .await
                .unwrap();
            {
                let request = requests.subscribe(REGISTERED_TOPIC);
                tokio::pin!(request);
                tokio::select! {
                    result = &mut request => panic!("the responder has not replied: {result:?}"),
                    _ = observed.notified() => {}
                }
            }
            let closed = self.connections.server.closed().await;
            let retried = requests.subscribe(REGISTERED_TOPIC).await;
            (closed, retried)
        };

        within_timeout(async {
            tokio::select! {
                result = requesting => result,
                result = self.serve(SubscriptionResponder { observed: Some(&observed) }) => {
                    panic!("the pending responder stopped unexpectedly: {result:?}")
                }
            }
        })
        .await
    }

    pub async fn close(self) {
        self.host.close().await;
    }

    async fn serve_observed_requests(&self) -> Vec<RequestId> {
        let mut stream = self
            .connections
            .server
            .accept_request_stream()
            .await
            .unwrap();
        let processor = RequestProcessor::new(
            SubscriptionResponder { observed: None },
            MessageLimits::default(),
        );
        let mut request_ids = Vec::new();
        let mut output = Vec::new();
        for _ in REQUEST_TOPICS {
            let bytes = stream.read().await.unwrap().unwrap();
            request_ids.push(
                FrameCodec::default()
                    .decode(bytes)
                    .unwrap()
                    .unwrap()
                    .frame
                    .request_id,
            );
            processor
                .handle_next(bytes, &mut output)
                .await
                .unwrap()
                .unwrap();
            stream.write(&output).await.unwrap();
            output.clear();
        }
        request_ids
    }

    async fn serve<Responder: RequestHandler>(
        &self,
        responder: Responder,
    ) -> Result<(), ServeRequestsError<Responder::Error>> {
        let processor = RequestProcessor::new(responder, MessageLimits::default());
        let mut requests = self
            .connections
            .server
            .accept_requests(Instant::now() + REQUEST_TIMEOUT)
            .await?;
        requests.serve(&processor, REQUEST_TIMEOUT).await
    }
}

fn subscription_outcome(
    result: Result<(), RequestExchangeError>,
) -> Result<(), SubscriptionRejection> {
    match result {
        Ok(()) => Ok(()),
        Err(RequestExchangeError::SubscriptionRejected(reason)) => Err(reason),
        Err(error) => panic!("the subscription exchange failed: {error}"),
    }
}

struct SubscriptionResponder<'a> {
    observed: Option<&'a Notify>,
}

impl RequestHandler for SubscriptionResponder<'_> {
    type PublicationOutput = ();
    type Error = ResponderError;

    async fn publish(
        &self,
        _publication: Publication<'_>,
    ) -> Result<Result<(), PublishRejection>, Self::Error> {
        Err(RequestProcessingError::UnexpectedRequest.into())
    }

    async fn subscribe(
        &self,
        topic_id: TopicId,
    ) -> Result<Result<(), SubscriptionRejection>, Self::Error> {
        if let Some(observed) = self.observed {
            observed.notify_one();
            return std::future::pending().await;
        }
        Ok(if topic_id == REGISTERED_TOPIC {
            Ok(())
        } else {
            Err(SubscriptionRejection::TopicNotRegistered)
        })
    }

    async fn unsubscribe(
        &self,
        _topic_id: TopicId,
    ) -> Result<Result<(), SubscriptionRejection>, Self::Error> {
        Err(RequestProcessingError::UnexpectedRequest.into())
    }

    async fn subscribe_client(
        &self,
        _client_id: ClientId,
        _topic_id: TopicId,
    ) -> Result<Result<(), SubscriptionRejection>, Self::Error> {
        Err(RequestProcessingError::UnexpectedRequest.into())
    }

    async fn unsubscribe_client(
        &self,
        _client_id: ClientId,
        _topic_id: TopicId,
    ) -> Result<Result<(), SubscriptionRejection>, Self::Error> {
        Err(RequestProcessingError::UnexpectedRequest.into())
    }

    async fn grant_publication(
        &self,
        _client_id: ClientId,
        _topic_id: TopicId,
    ) -> Result<Result<(), PublicationPermissionRejection>, Self::Error> {
        Err(RequestProcessingError::UnexpectedRequest.into())
    }

    async fn revoke_publication(
        &self,
        _client_id: ClientId,
        _topic_id: TopicId,
    ) -> Result<Result<(), PublicationPermissionRejection>, Self::Error> {
        Err(RequestProcessingError::UnexpectedRequest.into())
    }
}
