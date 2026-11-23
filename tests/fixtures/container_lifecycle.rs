use std::io;
use std::sync::{Arc, Mutex};

pub const CONTAINER_NAME: &str = "owned-test-container";
pub const UNRELATED_CONTAINER: &str = "another-test-container";
pub const CREATE_ARGUMENTS: &[&str] = &["--pull=never", "test-image"];

type CommandResult = Result<String, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Clone)]
pub struct Commands {
    state: Arc<Mutex<State>>,
}

struct State {
    lose_create_reply: bool,
    containers: Vec<String>,
    removals: Vec<String>,
}

pub fn commands_losing_the_create_reply() -> Commands {
    commands(true)
}

pub fn successful_commands() -> Commands {
    commands(false)
}

fn commands(lose_create_reply: bool) -> Commands {
    Commands {
        state: Arc::new(Mutex::new(State {
            lose_create_reply,
            containers: vec![UNRELATED_CONTAINER.to_owned()],
            removals: Vec::new(),
        })),
    }
}

impl Commands {
    pub fn remaining(&self) -> Vec<String> {
        self.state.lock().unwrap().containers.clone()
    }

    pub fn removals(&self) -> Vec<String> {
        self.state.lock().unwrap().removals.clone()
    }
}

pub fn runner(commands: Commands) -> impl FnMut(&[&str]) -> CommandResult {
    move |arguments| {
        let mut state = commands.state.lock().unwrap();
        match arguments {
            ["create", "--name", name, "--pull=never", "test-image"] => {
                state.containers.push((*name).to_owned());
                if state.lose_create_reply {
                    return Err(
                        io::Error::new(io::ErrorKind::TimedOut, "create reply was lost").into(),
                    );
                }
                Ok("created-container-id".into())
            }
            ["rm", "--force", name] => {
                state.removals.push((*name).to_owned());
                state
                    .containers
                    .retain(|container| container.as_str() != *name);
                Ok(String::new())
            }
            _ => panic!("unexpected Docker arguments: {arguments:?}"),
        }
    }
}
