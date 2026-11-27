//! A load test shaped like one game zone.
//!
//! Authenticated players connect to the relay. A zone server learns who they
//! are from presence events, lets each of them publish inputs and subscribes
//! each of them to the zone's state. Players then send inputs at a fixed tick
//! rate while the zone server broadcasts state to all of them, both as
//! unreliable datagrams, and the test reports what arrived and how late.
//!
//! The relay runs with the server binary's default capacities, in the same
//! process as its clients, so the figures describe this machine doing both
//! jobs. They are a floor for the relay alone, not its limit.
//!
//! A message the test could not hand to the relay counts as lost, and a run
//! in which that happened, or in which nothing was sent, ends with an error:
//! its figures do not describe the scenario that was asked for.
//!
//! ```text
//! cargo bench --bench player_load -- --players 500 --duration-secs 10
//! ```

#[path = "player_load/arguments.rs"]
pub(crate) mod arguments;
#[path = "player_load/receives.rs"]
pub(crate) mod receives;
#[path = "player_load/schedule.rs"]
pub(crate) mod schedule;
#[path = "player_load/sends.rs"]
pub(crate) mod sends;

#[cfg(test)]
#[allow(
    dead_code,
    unused_imports,
    reason = "the benchmark has no test harness; player_load_checks runs these tests"
)]
#[path = "player_load/checks/window.rs"]
mod window_checks;

use ::authentication::{AuthenticatedIdentity, AuthenticationFuture, AuthenticationGateway};
use ::relay::{QuicServer, QuicServerConfig, RelayLimits, RelayMetricsSnapshot};
use arguments::rate;
use clap::{Arg, ArgAction, Command, value_parser};
use communication::quic::ClientConfig;
use communication::quic::tls::{
    client_config_from_pem, client_config_with_identity_from_pem,
    server_config_with_optional_client_auth_from_pem,
};
use communication::{
    ClientId, PresenceEvent, ReceiveError, RelayConnection, RelayConnectionConfig, RelayReceiver,
    RelaySender, TopicId,
};
use receives::{ReceiveFailures, receive_before};
use schedule::{PublicationSchedule, publication_period};
use sends::{Sends, problems};
use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tls_fixtures::SelfSignedIdentity;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};

type Error = Box<dyn std::error::Error + Send + Sync>;

const SERVER_NAME: &str = "localhost";
const INPUT: TopicId = TopicId(1);
const STATE: TopicId = TopicId(2);
const INPUT_BYTES: usize = 32;
const TIMESTAMP_BYTES: usize = size_of::<u64>();
const CONNECTIONS_AT_ONCE: usize = 50;
const SETUP_TIMEOUT: Duration = Duration::from_secs(60);
const SETTLE: Duration = Duration::from_millis(500);
const DRAIN: Duration = Duration::from_secs(2);

// The server binary's defaults, so the result describes what ships.
const COMMAND_CAPACITY: usize = 256;
const PLAYER_MAILBOX: usize = 256;
const SERVICE_MAILBOX: usize = 4096;
const DELIVERY_BATCH: usize = 16;
const RELIABLE_LANES: usize = 8;

#[derive(Clone, Copy)]
struct Scenario {
    players: usize,
    input_hz: u32,
    state_hz: u32,
    state_bytes: usize,
    duration: Duration,
    workers: usize,
}

/// The measured part of the run, shared by every task.
#[derive(Clone, Copy)]
struct Window {
    epoch: Instant,
    start: Instant,
    end: Instant,
    final_tick_allowance: Duration,
}

impl Window {
    fn stamp(&self) -> [u8; TIMESTAMP_BYTES] {
        (self.epoch.elapsed().as_nanos() as u64).to_le_bytes()
    }

    /// Measures actual send-to-arrival time, including the final scheduled
    /// publications that the runtime wakes just after the nominal window.
    fn delay_of(&self, payload: &[u8]) -> Option<Duration> {
        let stamp = payload.first_chunk::<TIMESTAMP_BYTES>()?;
        let sent = self.epoch + Duration::from_nanos(u64::from_le_bytes(*stamp));
        (sent >= self.start && sent < self.sending_deadline()).then(|| sent.elapsed())
    }

    fn sending_deadline(&self) -> Instant {
        self.end + self.final_tick_allowance
    }

    fn drain_deadline(&self) -> Instant {
        self.sending_deadline() + DRAIN
    }
}

#[derive(Default)]
struct Arrivals {
    count: u64,
    delays_us: Vec<u32>,
}

impl Arrivals {
    fn record(&mut self, delay: Duration) {
        self.count += 1;
        self.delays_us
            .push(u32::try_from(delay.as_micros()).unwrap_or(u32::MAX));
    }

    fn merge(&mut self, other: Self) {
        self.count += other.count;
        self.delays_us.extend(other.delays_us);
    }

    fn percentile_ms(&mut self, percentile: usize) -> f64 {
        if self.delays_us.is_empty() {
            return f64::NAN;
        }
        self.delays_us.sort_unstable();
        let index = (self.delays_us.len() - 1) * percentile / 100;
        f64::from(self.delays_us[index]) / 1000.0
    }
}

struct Reception {
    arrivals: Arrivals,
    senders: HashSet<ClientId>,
    outcome: Result<(), ReceiveError>,
}

/// Accepts any token and uses it as the player's account name.
struct AnyToken;

impl AuthenticationGateway for AnyToken {
    fn authenticate<'a>(&'a self, token: &'a str) -> AuthenticationFuture<'a> {
        Box::pin(async move {
            let expires = SystemTime::now() + Duration::from_secs(3600);
            AuthenticatedIdentity::new("https://load.test", token, expires)
        })
    }
}

fn main() -> Result<(), Error> {
    let scenario = scenario();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(scenario.workers)
        .enable_all()
        .build()?
        .block_on(run(scenario))
}

fn scenario() -> Scenario {
    let count = |name: &'static str, default: &'static str, help: &'static str| {
        Arg::new(name)
            .long(name)
            .value_parser(value_parser!(NonZeroUsize))
            .default_value(default)
            .help(help)
    };
    let cores = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
    let matches = Command::new("player_load")
        .about("Measures one zone: players send inputs, the zone server broadcasts state")
        .arg(count("players", "200", "Authenticated players"))
        .arg(rate(
            "input-hz",
            "20",
            "Inputs each player sends per second",
        ))
        .arg(rate(
            "state-hz",
            "20",
            "State updates the zone sends per second",
        ))
        .arg(count("state-bytes", "200", "Size of one state update"))
        .arg(count("duration-secs", "10", "Length of the measured phase"))
        .arg(
            count("workers", "1", "Runtime threads; defaults to every core")
                .default_value(cores.to_string()),
        )
        .arg(
            Arg::new("bench")
                .long("bench")
                .hide(true)
                .action(ArgAction::SetTrue),
        )
        .get_matches();
    let value = |name: &str| {
        matches
            .get_one::<NonZeroUsize>(name)
            .expect("defaulted")
            .get()
    };
    Scenario {
        players: value("players"),
        input_hz: *matches.get_one::<u32>("input-hz").expect("defaulted"),
        state_hz: *matches.get_one::<u32>("state-hz").expect("defaulted"),
        state_bytes: value("state-bytes").max(TIMESTAMP_BYTES),
        duration: Duration::from_secs(value("duration-secs") as u64),
        workers: value("workers"),
    }
}

fn relay_config(players: usize) -> QuicServerConfig {
    let capacity = |value| NonZeroUsize::new(value).expect("capacities are positive");
    QuicServerConfig {
        authentication: Some(Arc::new(AnyToken)),
        command_capacity: capacity(COMMAND_CAPACITY),
        client_mailbox_capacity: capacity(PLAYER_MAILBOX),
        max_connections: capacity(players + 16),
        encoded_delivery_capacity: capacity(1),
        delivery_batch_size: capacity(DELIVERY_BATCH),
        limits: RelayLimits {
            service_mailbox_capacity: Some(capacity(SERVICE_MAILBOX.max(players * 2))),
            reliable_lanes: capacity(RELIABLE_LANES),
            ..RelayLimits::default()
        },
        ..Default::default()
    }
}

async fn connect(
    address: SocketAddr,
    tls: ClientConfig,
    token: Option<String>,
) -> Result<RelayConnection, Error> {
    let mut config = RelayConnectionConfig::new(address, SERVER_NAME, tls);
    config.connect_timeout = SETUP_TIMEOUT;
    if let Some(token) = token {
        config = config.with_access_token(token);
    }
    Ok(RelayConnection::connect(config).await?)
}

async fn connect_players(
    address: SocketAddr,
    tls: &ClientConfig,
    players: usize,
) -> Result<Vec<RelayConnection>, Error> {
    let mut connected = Vec::with_capacity(players);
    let indexes: Vec<usize> = (0..players).collect();
    for group in indexes.chunks(CONNECTIONS_AT_ONCE) {
        let mut connecting = JoinSet::new();
        for index in group {
            connecting.spawn(connect(
                address,
                tls.clone(),
                Some(format!("player-{index}")),
            ));
        }
        while let Some(joined) = connecting.join_next().await {
            connected.push(joined??);
        }
    }
    Ok(connected)
}

/// Does what a zone server does when it starts: finds out who is online from
/// the relay, then gives every player its rights and subscriptions.
async fn admit_players(
    sender: &mut RelaySender,
    receiver: &mut RelayReceiver,
    players: usize,
) -> Result<(), Error> {
    sender.create_topic(INPUT).await?;
    sender.create_topic(STATE).await?;
    sender.subscribe(INPUT).await?;
    sender.subscribe(TopicId::PRESENCE).await?;
    let mut online: Vec<ClientId> = Vec::with_capacity(players);
    while online.len() < players {
        let delivery = timeout(SETUP_TIMEOUT, receiver.receive()).await??;
        if delivery.topic_id != TopicId::PRESENCE {
            continue;
        }
        if let PresenceEvent::Connected(player) = PresenceEvent::decode(delivery.payload)? {
            online.push(player.client_id);
        }
    }
    for player in online {
        sender.grant_publication(player, INPUT).await?;
        sender.subscribe_client(player, STATE).await?;
    }
    Ok(())
}

async fn publish_at(
    mut sender: RelaySender,
    topic: TopicId,
    bytes: usize,
    hz: u32,
    first: Instant,
    window: Window,
) -> Sends {
    let mut payload = vec![0; bytes];
    let mut schedule = PublicationSchedule::new(first, window.end, hz);
    let mut sends = Sends::for_plan(schedule.planned());
    while let Some(scheduled) = schedule.next_tick().await {
        sends.record_scheduling_delay(scheduled.elapsed());
        payload[..TIMESTAMP_BYTES].copy_from_slice(&window.stamp());
        sends.record(sender.publish_unreliable(topic, &payload).await);
    }
    sends
}

/// Receives the planned publications, including delayed final ticks, until
/// their drain deadline, recording latency and who sent them.
async fn receive_on(mut receiver: RelayReceiver, topic: TopicId, window: Window) -> Reception {
    let (mut arrivals, mut senders) = (Arrivals::default(), HashSet::new());
    let outcome = loop {
        let delivery = match receive_before(window.drain_deadline(), receiver.receive()).await {
            Ok(Some(delivery)) => delivery,
            Ok(None) => break Ok(()),
            Err(error) => break Err(error),
        };
        if delivery.topic_id == topic
            && let Some(delay) = window.delay_of(delivery.payload)
        {
            arrivals.record(delay);
            senders.insert(delivery.sender);
        }
    };
    Reception {
        arrivals,
        senders,
        outcome,
    }
}

async fn run(scenario: Scenario) -> Result<(), Error> {
    let identity = SelfSignedIdentity::generate(SERVER_NAME)?;
    let (certificate, key) = (
        identity.certificate.as_bytes(),
        identity.private_key.as_bytes(),
    );
    let server = QuicServer::bind(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        server_config_with_optional_client_auth_from_pem(certificate, key, certificate)?,
        relay_config(scenario.players),
    )?;
    let address = server.local_addr()?;
    let setup = Instant::now();
    let players = connect_players(
        address,
        &client_config_from_pem(certificate)?,
        scenario.players,
    )
    .await?;
    let zone_tls = client_config_with_identity_from_pem(certificate, certificate, key)?;
    let (mut zone_sender, mut zone_receiver) = connect(address, zone_tls, None).await?.split();
    admit_players(&mut zone_sender, &mut zone_receiver, scenario.players).await?;
    let setup = setup.elapsed();

    let epoch = Instant::now();
    let start = epoch + SETTLE;
    let window = Window {
        epoch,
        start,
        end: start + scenario.duration,
        final_tick_allowance: publication_period(scenario.input_hz)
            .max(publication_period(scenario.state_hz)),
    };
    let input_period = publication_period(scenario.input_hz);
    let mut inputs_sent = JoinSet::new();
    let mut state_received = JoinSet::new();
    for (index, player) in players.into_iter().enumerate() {
        let (sender, receiver) = player.split();
        // Spread the players over the tick so they do not all send at once.
        let first = start + input_period * index as u32 / scenario.players as u32;
        inputs_sent.spawn(publish_at(
            sender,
            INPUT,
            INPUT_BYTES,
            scenario.input_hz,
            first,
            window,
        ));
        state_received.spawn(receive_on(receiver, STATE, window));
    }
    let zone_inputs = tokio::spawn(receive_on(zone_receiver, INPUT, window));
    let state_sent = publish_at(
        zone_sender,
        STATE,
        scenario.state_bytes,
        scenario.state_hz,
        start,
        window,
    )
    .await;

    let mut inputs_offered = Sends::default();
    while let Some(sent) = inputs_sent.join_next().await {
        inputs_offered.merge(sent?);
    }
    let mut state = Arrivals::default();
    let mut receive_failures = ReceiveFailures::default();
    while let Some(received) = state_received.join_next().await {
        let received = received?;
        receive_failures.record("state", received.outcome);
        state.merge(received.arrivals);
    }
    let inputs = zone_inputs.await?;
    receive_failures.record("input", inputs.outcome);
    let totals = server.metrics().snapshot();
    server.shutdown().await?;

    let mut problems = problems(&inputs_offered, &state_sent);
    problems.extend(receive_failures.problem());
    Measurements {
        setup,
        inputs_offered,
        inputs: inputs.arrivals,
        input_senders: inputs.senders.len(),
        state_sent,
        state,
        receive_failures,
        totals,
    }
    .print(scenario);
    if problems.is_empty() {
        return Ok(());
    }
    Err(format!(
        "the run did not carry out its scenario: {}",
        problems.join("; ")
    )
    .into())
}

/// Everything one run observed.
struct Measurements {
    setup: Duration,
    inputs_offered: Sends,
    inputs: Arrivals,
    input_senders: usize,
    state_sent: Sends,
    state: Arrivals,
    receive_failures: ReceiveFailures,
    totals: RelayMetricsSnapshot,
}

impl Measurements {
    fn print(mut self, scenario: Scenario) {
        let (inputs, state) = (&mut self.inputs, &mut self.state);
        let (setup, input_senders, totals) = (self.setup, self.input_senders, self.totals);
        let (inputs_offered, inputs_failed) = (
            self.inputs_offered.attempted(),
            self.inputs_offered.failed(),
        );
        let (inputs_planned, inputs_missed) =
            (self.inputs_offered.planned(), self.inputs_offered.missed());
        let (state_sent, state_failed) = (self.state_sent.attempted(), self.state_sent.failed());
        let (state_planned, state_missed) = (self.state_sent.planned(), self.state_sent.missed());
        let lost = |arrived: u64, expected: u64| {
            100.0 * expected.saturating_sub(arrived) as f64 / expected.max(1) as f64
        };
        // Expected from every update the scenario called for, sent or not.
        let state_expected = state_planned * scenario.players as u64;
        let seconds = scenario.duration.as_secs_f64();
        println!(
            "scenario: {} players, inputs {} Hz, state {} Hz x {} bytes, {seconds:.0} s, {} threads",
            scenario.players,
            scenario.input_hz,
            scenario.state_hz,
            scenario.state_bytes,
            scenario.workers
        );
        println!(
            "setup: {:.1} s to connect, authenticate and admit every player",
            setup.as_secs_f64()
        );
        let (input_p50, input_p99) = (inputs.percentile_ms(50), inputs.percentile_ms(99));
        let (state_p50, state_p99) = (state.percentile_ms(50), state.percentile_ms(99));
        println!(
            "inputs (players -> zone): {inputs_planned} planned, {inputs_offered} attempted, {inputs_failed} failed to send, {inputs_missed} missed ticks, {} arrived, {:.2}% lost, p50 {input_p50:.2} ms, p99 {input_p99:.2} ms, from {input_senders} distinct senders",
            inputs.count,
            lost(inputs.count, inputs_planned),
        );
        println!(
            "state (zone -> players): {state_planned} updates planned, {state_sent} attempted, {state_failed} failed to send, {state_missed} missed ticks, {state_expected} deliveries expected, {} arrived, {:.2}% lost, p50 {state_p50:.2} ms, p99 {state_p99:.2} ms",
            state.count,
            lost(state.count, state_expected),
        );
        println!(
            "reception: {} receivers failed before the drain deadline",
            self.receive_failures.count()
        );
        println!(
            "delivered per scheduled second: {:.0} messages",
            (inputs.count + state.count) as f64 / seconds
        );
        println!(
            "scheduling: final ticks have one extra period (inputs {:.2} ms, state {:.2} ms); maximum send lateness: inputs {:.2} ms, state {:.2} ms; p50/p99 measure send-to-arrival",
            publication_period(scenario.input_hz).as_secs_f64() * 1000.0,
            publication_period(scenario.state_hz).as_secs_f64() * 1000.0,
            self.inputs_offered.max_scheduling_delay().as_secs_f64() * 1000.0,
            self.state_sent.max_scheduling_delay().as_secs_f64() * 1000.0,
        );
        println!(
            "relay totals: {} slow clients disconnected, {} mailbox overflows, {} datagrams dropped, {} publications rejected busy, {} too large, {} connections refused",
            totals.slow_clients_disconnected,
            totals.unreliable_mailbox_overflows,
            totals.unreliable_deliveries_dropped,
            totals.publications_rejected_busy,
            totals.publications_too_large,
            totals.connections_refused
        );
    }
}
