//! The demo is shown to people, so it must keep playing to its end.

use std::process::Command;

const WHAT_A_PLAYER_OF_THE_FOREST_SEES: &str =
    "receives 7 bytes: entity 7 at (1234.6, 12.3, 876.5)";
const THE_LAST_LINE: &str = "End of the demo.";

#[test]
fn the_whole_story_plays_to_its_end() {
    let demo = Command::new(env!("CARGO_BIN_EXE_demo"))
        .arg("--fast")
        .output()
        .unwrap();

    let told = String::from_utf8_lossy(&demo.stdout);

    assert!(
        demo.status.success(),
        "{}",
        String::from_utf8_lossy(&demo.stderr)
    );
    assert!(told.contains(WHAT_A_PLAYER_OF_THE_FOREST_SEES));
    assert!(told.contains(THE_LAST_LINE));
}

#[test]
fn an_unknown_option_is_refused_with_the_usage() {
    let demo = Command::new(env!("CARGO_BIN_EXE_demo"))
        .arg("--slow")
        .output()
        .unwrap();

    let complaint = String::from_utf8_lossy(&demo.stderr);

    assert!(!demo.status.success());
    assert!(complaint.contains("Usage: demo"));
}
