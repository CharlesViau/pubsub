#[path = "../fixtures/session_expiration.rs"]
mod fixtures;

#[tokio::test(start_paused = true)]
async fn a_refresh_ready_with_the_old_timer_only_expires_at_the_new_deadline() {
    let observed = fixtures::expiration_polls_around_a_refresh().await;

    assert_eq!(observed, (true, false, true));
}
