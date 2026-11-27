use super::fixtures::*;

const RELIABLE_LANES_VARIABLE: &str = "PUBSUB_RELIABLE_LANES";
const RELIABLE_LANES_OPTION: &str = "--reliable-lanes";
/// One more than a client accepts, so the server refuses to start and names
/// the value it was given.
const TOO_MANY_RELIABLE_LANES: &str = "65";
const TOO_MANY_RELIABLE_LANES_REFUSAL: &str = "65 reliable lanes";
const ACCEPTED_RELIABLE_LANES: &str = "2";
const A_MALFORMED_SETTINGS_FILE: &str = "PUBSUB RELIABLE LANES=2\n";

fn a_settings_file_with_too_many_reliable_lanes() -> String {
    format!("{RELIABLE_LANES_VARIABLE}={TOO_MANY_RELIABLE_LANES}\n")
}

#[tokio::test]
async fn a_setting_can_be_given_as_an_environment_variable() {
    let fixture =
        a_server_process().with_variable(RELIABLE_LANES_VARIABLE, TOO_MANY_RELIABLE_LANES);

    let output = fixture.output().await;

    assert!(String::from_utf8_lossy(&output.stderr).contains(TOO_MANY_RELIABLE_LANES_REFUSAL));
}

#[tokio::test]
async fn an_option_wins_over_its_environment_variable() {
    let fixture = a_server_process()
        .with_variable(RELIABLE_LANES_VARIABLE, TOO_MANY_RELIABLE_LANES)
        .with_option(RELIABLE_LANES_OPTION, ACCEPTED_RELIABLE_LANES);

    let listening = fixture.starts_listening().await;

    assert!(listening);
}

#[tokio::test]
async fn required_settings_can_come_from_the_environment() {
    let fixture = a_server_process()
        .without_option("--cert")
        .without_option("--key")
        .with_variable("PUBSUB_CERT", CERTIFICATE_FILE)
        .with_variable("PUBSUB_KEY", PRIVATE_KEY_FILE);

    let listening = fixture.starts_listening().await;

    assert!(listening);
}

#[tokio::test]
async fn one_variable_can_list_several_topics() {
    let fixture = a_server_process()
        .without_option("--topic")
        .with_variable("PUBSUB_TOPIC", &both_topics_in_one_value());
    let mut server = fixture.start().await;
    let mut client = server.connect().await;

    let subscriptions = [
        client.subscribe(a_topic()).await.is_ok(),
        client.subscribe(another_topic()).await.is_ok(),
    ];
    client.close().await.unwrap();
    server.stop().await;

    assert_eq!(subscriptions, [true, true]);
}

#[tokio::test]
async fn a_switch_set_to_false_in_the_environment_asks_for_nothing_else() {
    let fixture = a_server_process().with_variable("PUBSUB_OIDC_ALLOW_LOOPBACK_HTTP", "false");

    let listening = fixture.starts_listening().await;

    assert!(listening);
}

#[tokio::test]
async fn a_settings_file_in_the_working_directory_is_read() {
    let fixture =
        a_server_process().with_settings_file(&a_settings_file_with_too_many_reliable_lanes());

    let output = fixture.output().await;

    assert!(String::from_utf8_lossy(&output.stderr).contains(TOO_MANY_RELIABLE_LANES_REFUSAL));
}

#[tokio::test]
async fn an_environment_variable_wins_over_the_settings_file() {
    let fixture = a_server_process()
        .with_settings_file(&a_settings_file_with_too_many_reliable_lanes())
        .with_variable(RELIABLE_LANES_VARIABLE, ACCEPTED_RELIABLE_LANES);

    let listening = fixture.starts_listening().await;

    assert!(listening);
}

#[tokio::test]
async fn a_malformed_settings_file_is_reported_by_name() {
    let fixture = a_server_process().with_settings_file(A_MALFORMED_SETTINGS_FILE);

    let output = fixture.output().await;

    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains(".env"));
}
