pub(crate) mod churn;
mod client_connector;
pub(crate) mod network;
mod publisher;
pub(crate) mod subscriber;

pub use churn::ChurnResult;
pub use publisher::PublisherResult;
pub use subscriber::{SlowResult, SubscriberResult};

use crate::progress::{self, Progress};
use crate::topic_assignment::round_robin_topic;
use crate::traffic::{TrafficMeasurement, TrafficSample, invalid_snapshot};
use crate::{config::Config, schedule::Schedule};
use communication::RelayConnection;
use communication::TopicId;
use network::Network;
use std::time::{Duration, Instant};
use tokio::{
    task::JoinSet,
    time::{sleep_until, timeout},
};

pub type Error = Box<dyn std::error::Error + Send + Sync>;
const SETUP_TIMEOUT: Duration = Duration::from_secs(120);
const START_LEAD: Duration = Duration::from_millis(100);

#[derive(Default)]
pub struct RunResult {
    pub traffic: Option<TrafficMeasurement>,
    pub publishers: Vec<PublisherResult>,
    pub subscribers: Vec<SubscriberResult>,
    pub slow_subscribers: Vec<SlowResult>,
    pub churn: Vec<ChurnResult>,
    pub cleanup_errors: Vec<String>,
}

enum Participant {
    Publisher(usize, RelayConnection),
    Subscriber(TopicId, RelayConnection),
    Slow(RelayConnection),
}

enum Outcome {
    Publisher(PublisherResult),
    Subscriber(SubscriberResult),
    Slow(SlowResult),
    Churn(ChurnResult),
}

type ParticipantTasks = JoinSet<(Option<RelayConnection>, Outcome)>;

pub async fn run(config: &Config) -> Result<(u64, RunResult), Error> {
    let started = Instant::now();
    progress::scenario(config);
    phase(started, "setup");
    let mut network = Network::bind(config).await?;
    let participants = timeout(SETUP_TIMEOUT, connect_participants(&network, config)).await??;
    let traffic_before = network.snapshot_traffic().await?;
    if traffic_before.counters.connections != config.total_connections() {
        return Err(invalid_snapshot(
            "the traffic observer did not capture every workload connection",
        )
        .into());
    }
    let schedule = Schedule::new(config, Instant::now() + START_LEAD);
    let mut progress = Progress::new(config.terminal);
    let mut tasks = spawn_participants(participants, config, schedule, &mut progress);
    spawn_churn(&mut tasks, &network, config, schedule, &mut progress);
    let phases = announce_phases(started, schedule);
    let updates = progress.observe(started, schedule);
    let collection = collect(&mut tasks);
    let ((), (), (clients, mut result)) = tokio::join!(phases, updates, collection);
    match finish_traffic_observation(&mut network, traffic_before).await {
        Ok(traffic) => result.traffic = Some(traffic),
        Err(error) => result
            .cleanup_errors
            .push(format!("Traffic observation failed: {error}")),
    }
    phase(started, "cleanup");
    close_clients(clients, &mut result).await;
    if let Err(error) = network.shutdown().await {
        result.cleanup_errors.push(error.to_string());
    }
    phase(started, "complete");
    Ok((schedule.measured_publications(), result))
}

async fn finish_traffic_observation(
    network: &mut Network,
    before: TrafficSample,
) -> Result<TrafficMeasurement, Error> {
    let after = network.snapshot_traffic().await?;
    let elapsed = after
        .elapsed
        .checked_sub(before.elapsed)
        .ok_or_else(|| invalid_snapshot("the traffic observation clock moved backwards"))?;
    Ok(TrafficMeasurement::between(
        before.counters,
        after.counters,
        elapsed,
    )?)
}

async fn connect_participants(
    network: &Network,
    config: &Config,
) -> Result<Vec<Participant>, Error> {
    let mut participants = Vec::with_capacity(config.total_connections());
    for topic in 1..=config.topics {
        for _ in 0..config.subscribers_per_topic {
            let mut client = network.connect(false).await?;
            client.subscribe(TopicId(topic as u32)).await?;
            participants.push(Participant::Subscriber(TopicId(topic as u32), client));
        }
        if config.terminal {
            eprintln!(
                "[setup] Topic {topic}: {} subscribers connected and acknowledged",
                config.subscribers_per_topic
            );
        }
    }
    for index in 0..config.slow_subscribers {
        let mut client = network.connect(true).await?;
        client
            .subscribe(round_robin_topic(index, config.topics))
            .await?;
        participants.push(Participant::Slow(client));
    }
    for id in 0..config.publishers {
        let mut client = network.connect(false).await?;
        client
            .unsubscribe(round_robin_topic(id, config.topics))
            .await?;
        participants.push(Participant::Publisher(id, client));
    }
    if config.terminal {
        eprintln!(
            "[setup] {} publishers and {} blocked subscribers ready",
            config.publishers, config.slow_subscribers
        );
    }
    Ok(participants)
}

fn spawn_participants(
    participants: Vec<Participant>,
    config: &Config,
    schedule: Schedule,
    progress: &mut Progress,
) -> ParticipantTasks {
    let mut tasks = JoinSet::new();
    let (publishers, topics, payload_bytes) =
        (config.publishers, config.topics, config.payload_bytes);
    for participant in participants {
        let activity = progress.register();
        tasks.spawn(async move {
            match participant {
                Participant::Publisher(id, mut client) => {
                    let topic = round_robin_topic(id, topics);
                    let result = publisher::publish(
                        &mut client,
                        id,
                        topic,
                        payload_bytes,
                        schedule,
                        activity,
                    )
                    .await;
                    (Some(client), Outcome::Publisher(result))
                }
                Participant::Subscriber(topic, mut client) => {
                    let result = subscriber::receive(
                        &mut client,
                        topic,
                        publishers,
                        topics,
                        payload_bytes,
                        schedule,
                        activity,
                    )
                    .await;
                    (Some(client), Outcome::Subscriber(result))
                }
                Participant::Slow(mut client) => {
                    let result = subscriber::observe_slow(&mut client, schedule).await;
                    match &result {
                        SlowResult::ResynchronizationRequired => activity.resynchronized(),
                        SlowResult::Failed(_) => activity.failed(),
                        SlowResult::NotTriggered => {}
                    }
                    (Some(client), Outcome::Slow(result))
                }
            }
        });
    }
    tasks
}

fn spawn_churn(
    tasks: &mut ParticipantTasks,
    network: &Network,
    config: &Config,
    schedule: Schedule,
    progress: &mut Progress,
) {
    let settings = churn::ChurnSettings::new(config);
    for id in 0..config.churn_clients {
        let connector = network.connector();
        let activity = progress.register();
        tasks.spawn(async move {
            let result = churn::run(connector, id, settings, schedule, activity).await;
            (None, Outcome::Churn(result))
        });
    }
}

async fn collect(tasks: &mut ParticipantTasks) -> (Vec<RelayConnection>, RunResult) {
    let mut clients = Vec::new();
    let mut result = RunResult::default();
    while let Some(task) = tasks.join_next().await {
        match task {
            Ok((client, outcome)) => {
                if let Some(client) = client {
                    clients.push(client);
                }
                match outcome {
                    Outcome::Publisher(value) => result.publishers.push(value),
                    Outcome::Subscriber(value) => result.subscribers.push(value),
                    Outcome::Slow(value) => result.slow_subscribers.push(value),
                    Outcome::Churn(value) => result.churn.push(value),
                }
            }
            Err(error) => result
                .cleanup_errors
                .push(format!("Participant task failed: {error}")),
        }
    }
    (clients, result)
}

async fn close_clients(clients: Vec<RelayConnection>, result: &mut RunResult) {
    let mut tasks = JoinSet::new();
    for client in clients {
        tasks.spawn(client.close());
    }
    while let Some(task) = tasks.join_next().await {
        match task {
            Ok(Ok(())) => {}
            Ok(Err(error)) => result.cleanup_errors.push(error.to_string()),
            Err(error) => result.cleanup_errors.push(error.to_string()),
        }
    }
}

async fn announce_phases(started: Instant, schedule: Schedule) {
    for (offset, name) in [
        (Duration::ZERO, "warmup"),
        (schedule.warmup, "measurement"),
        (schedule.active, "drain"),
    ] {
        sleep_until((schedule.epoch + offset).into()).await;
        phase(started, name);
    }
    sleep_until(schedule.drain_end().into()).await;
}

fn phase(started: Instant, name: &str) {
    eprintln!(
        "phase={name}, elapsed_s={:.6}",
        started.elapsed().as_secs_f64()
    );
}
