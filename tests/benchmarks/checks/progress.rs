use crate::progress::Progress;

#[test]
fn local_datagram_submissions_are_separate_from_reliable_acknowledgements() {
    let mut progress = Progress::new(true);
    let publisher = progress.register();
    publisher.published();
    publisher.submitted_unreliably();
    publisher.submitted_unreliably();

    let observed = progress.snapshot();

    assert_eq!(
        (observed.publications, observed.unreliable_submissions),
        (1, 2)
    );
}

#[test]
fn progress_combines_independent_participants_without_losing_earlier_counts() {
    let mut progress = Progress::new(true);
    let publisher = progress.register();
    let subscriber = progress.register();
    let visitor = progress.register();
    publisher.published();
    subscriber.received();
    subscriber.received();
    visitor.cycle_completed();
    visitor.failed();
    subscriber.resynchronized();

    let observed = progress.snapshot();

    assert_eq!(
        (
            observed.publications,
            observed.deliveries,
            observed.cycles,
            observed.failures,
            observed.resynchronized
        ),
        (1, 2, 1, 1, 1)
    );
}

#[test]
fn progress_counters_survive_the_participant_finishing() {
    let mut progress = Progress::new(true);
    let participant = progress.register();
    participant.published();
    drop(participant);

    assert_eq!(progress.snapshot().publications, 1);
}

#[test]
fn disabled_progress_does_not_collect_hot_path_statistics() {
    let mut progress = Progress::new(false);
    let participant = progress.register();
    participant.received();
    participant.failed();

    assert_eq!(progress.snapshot(), Default::default());
}
