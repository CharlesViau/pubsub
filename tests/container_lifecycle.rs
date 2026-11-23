#[path = "fixtures/commands/container.rs"]
mod container;
#[path = "fixtures/container_lifecycle.rs"]
mod fixtures;

use container::Container;
use fixtures::*;
use std::io;

#[test]
fn a_failed_create_response_removes_the_container_by_its_preselected_name() {
    let commands = commands_losing_the_create_reply();

    let result = Container::create(
        CONTAINER_NAME.into(),
        CREATE_ARGUMENTS,
        runner(commands.clone()),
    );

    let failure = result.err().expect("the create reply was lost");
    assert_eq!(
        (
            failure.downcast::<io::Error>().unwrap().kind(),
            commands.remaining(),
            commands.removals()
        ),
        (
            io::ErrorKind::TimedOut,
            vec![UNRELATED_CONTAINER.to_owned()],
            vec![CONTAINER_NAME.to_owned()]
        )
    );
}

#[test]
fn dropping_a_container_removes_only_its_owned_name() {
    let commands = successful_commands();
    let container = Container::create(
        CONTAINER_NAME.into(),
        CREATE_ARGUMENTS,
        runner(commands.clone()),
    )
    .unwrap();
    let name = container.name().to_owned();

    drop(container);

    assert_eq!(
        (name, commands.remaining(), commands.removals()),
        (
            CONTAINER_NAME.to_owned(),
            vec![UNRELATED_CONTAINER.to_owned()],
            vec![CONTAINER_NAME.to_owned()]
        )
    );
}

#[test]
fn explicit_removal_does_not_remove_the_container_again_on_drop() {
    let commands = successful_commands();
    let container = Container::create(
        CONTAINER_NAME.into(),
        CREATE_ARGUMENTS,
        runner(commands.clone()),
    )
    .unwrap();

    container.remove().unwrap();

    assert_eq!(
        (commands.remaining(), commands.removals()),
        (
            vec![UNRELATED_CONTAINER.to_owned()],
            vec![CONTAINER_NAME.to_owned()]
        )
    );
}
