//! How the demo speaks: a title for each act, one line for each event, and
//! the pace at which they appear.

use std::fmt::Display;
use std::io::{self, Write};
use std::time::Duration;

const RULE: &str = "==================================================================";
const NAME_WIDTH: usize = 11;
const BETWEEN_LINES: Duration = Duration::from_millis(350);
const BETWEEN_ACTS: Duration = Duration::from_millis(1500);

/// One line of the story: `say!(stage, who, "what {happened}")`.
macro_rules! say {
    ($stage:expr, $who:expr, $($what:tt)+) => {
        $stage.say($who, format_args!($($what)+)).await
    };
}

/// What just happened, in plain words: `explain!(stage, "why {it} matters")`.
macro_rules! explain {
    ($stage:expr, $($what:tt)+) => {
        $stage.explain(format_args!($($what)+)).await
    };
}

pub(crate) use {explain, say};

/// How the demo moves from one act to the next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pace {
    /// Waits for Enter before each act, for a presenter who talks in between.
    Presenter,
    /// Moves on by itself, slowly enough to read.
    Automatic,
    /// Does not wait at all.
    Fast,
}

pub struct Stage {
    pace: Pace,
    acts_opened: u32,
}

impl Stage {
    pub fn new(pace: Pace) -> Self {
        Self {
            pace,
            acts_opened: 0,
        }
    }

    /// Opens the next act, once the audience is ready for it.
    pub async fn act(&mut self, title: &str) {
        if self.acts_opened > 0 {
            self.wait_for_the_audience().await;
        }
        self.acts_opened += 1;
        show(format_args!(
            "\n{RULE}\n Act {} - {title}\n{RULE}",
            self.acts_opened
        ));
    }

    /// Something `who` did or saw.
    pub async fn say(&self, who: &str, what: impl Display) {
        self.leave_time_to_read().await;
        show(format_args!("  {who:<NAME_WIDTH$} {what}"));
    }

    /// What just happened, in plain words.
    pub async fn explain(&self, what: impl Display) {
        self.leave_time_to_read().await;
        show(format_args!("  > {what}"));
    }

    async fn leave_time_to_read(&self) {
        if self.pace != Pace::Fast {
            tokio::time::sleep(BETWEEN_LINES).await;
        }
    }

    async fn wait_for_the_audience(&self) {
        match self.pace {
            Pace::Presenter => wait_for_enter().await,
            Pace::Automatic => tokio::time::sleep(BETWEEN_ACTS).await,
            Pace::Fast => {}
        }
    }
}

fn show(line: std::fmt::Arguments<'_>) {
    println!("{line}");
    // The terminal shows each line as it happens, even through a pipe.
    let _ = io::stdout().flush();
}

async fn wait_for_enter() {
    show(format_args!("\n[press Enter to continue]"));
    // Reading the keyboard blocks, so it is kept off the threads that run
    // the relays.
    let _ = tokio::task::spawn_blocking(|| {
        let mut line = String::new();
        io::stdin().read_line(&mut line)
    })
    .await;
}
