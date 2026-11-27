use super::fixtures::*;
use super::settings_template::*;
use crate::cli::server_command;
use ::relay::ConnectionLimits;
use broker::BrokerSettings;
use std::ffi::OsStr;

#[test]
fn every_option_can_also_be_given_as_a_variable() {
    let command = server_command();

    let without_a_variable: Vec<String> = command
        .get_arguments()
        .filter(|option| option.get_env().is_none())
        .map(|option| option.get_id().to_string())
        .collect();

    assert_eq!(without_a_variable, Vec::<String>::new());
}

#[test]
fn a_variable_is_named_after_its_option() {
    let command = server_command();

    let variable = command
        .get_arguments()
        .find(|option| option.get_id() == AN_OPTION)
        .and_then(|option| option.get_env());

    assert_eq!(variable, Some(OsStr::new(THE_VARIABLE_OF_THAT_OPTION)));
}

#[test]
fn the_settings_template_lists_every_option_with_its_default() {
    let expected = expected_template();
    rewrite_template_when_asked(&expected);

    let documented = documented_template();

    assert_eq!(documented, expected, "{HOW_TO_UPDATE}");
}

#[test]
fn options_left_out_take_the_defaults_of_the_libraries_that_own_them() {
    let options = server_arguments().parse().unwrap();

    let used = (
        options.server.connection_limits.keep_alive_interval,
        options.server.topics[0].max_pending_messages.get(),
    );

    assert_eq!(
        used,
        (
            ConnectionLimits::default().keep_alive_interval,
            BrokerSettings::default().dynamic_topic_capacity,
        )
    );
}
