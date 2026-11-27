#[path = "../fixtures/authentication_refresh.rs"]
mod fixtures;

#[tokio::test]
async fn a_presence_snapshot_after_refresh_contains_the_renewed_identity() {
    let (observed, expected) = fixtures::refreshed_presence_snapshot().await;

    assert_eq!(observed, expected);
}
