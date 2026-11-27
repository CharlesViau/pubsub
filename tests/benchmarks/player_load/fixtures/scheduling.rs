use crate::schedule::PublicationSchedule;
use crate::sends::Sends;
use std::time::Duration;
use tokio::time::{Instant, advance};

const WINDOW: Duration = Duration::from_secs(1);
const STAGGER: Duration = Duration::from_millis(100);
const INPUT_HZ: u32 = 20;
const FINAL_TICK_BEFORE_END: Duration = Duration::from_micros(250);
const TIMER_DELAY_AFTER_END: Duration = Duration::from_micros(750);

pub fn a_parsed_rate(value: &str) -> Result<u32, clap::Error> {
    let arguments = clap::Command::new("schedule")
        .arg(crate::arguments::rate("hz", "20", "Publication rate"))
        .try_get_matches_from(["schedule", "--hz", value])?;
    Ok(*arguments.get_one::<u32>("hz").unwrap())
}

pub async fn a_publisher_resumed_after_its_deadline() -> Sends {
    let start = Instant::now();
    let mut schedule = PublicationSchedule::new(start, start + WINDOW, 4);
    let mut sends = Sends::for_plan(schedule.planned());
    while schedule.next_tick().await.is_some() {
        sends.record(Ok::<(), &str>(()));
        if sends.attempted() == 2 {
            advance(WINDOW).await;
        }
    }
    sends
}

pub async fn a_thirty_hertz_publisher() -> Sends {
    let start = Instant::now();
    complete_schedule(PublicationSchedule::new(start, start + WINDOW, 30)).await
}

pub async fn a_staggered_publisher() -> Sends {
    let start = Instant::now();
    complete_schedule(PublicationSchedule::new(start + STAGGER, start + WINDOW, 4)).await
}

pub async fn complete_schedule(mut schedule: PublicationSchedule) -> Sends {
    let mut sends = Sends::for_plan(schedule.planned());
    while schedule.next_tick().await.is_some() {
        sends.record(Ok::<(), &str>(()));
    }
    sends
}

pub async fn a_final_tick_resumed_after_the_window() -> (Sends, Option<Duration>) {
    let start = Instant::now();
    let period = Duration::from_secs(1) / INPUT_HZ;
    let first = start + period - FINAL_TICK_BEFORE_END;
    let end = start + WINDOW;
    let mut schedule = PublicationSchedule::new(first, end, INPUT_HZ);
    let mut sends = Sends::for_plan(schedule.planned());
    for _ in 1..schedule.planned() {
        if schedule.next_tick().await.is_some() {
            sends.record(Ok::<(), &str>(()));
        }
    }
    advance((end + TIMER_DELAY_AFTER_END).duration_since(Instant::now())).await;
    let final_tick = schedule.next_tick().await;
    if final_tick.is_some() {
        sends.record(Ok::<(), &str>(()));
    }
    (sends, final_tick.map(|scheduled| scheduled.elapsed()))
}
