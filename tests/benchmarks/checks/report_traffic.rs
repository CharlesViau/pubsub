use crate::unreliable_checks::fixtures::reported_udp_cost;

#[test]
fn udp_cost_uses_verified_deliveries_from_both_reliabilities() {
    let observed = [100, 80].map(reported_udp_cost);

    assert_eq!(
        observed,
        [
            ("3".into(), "1000.000000".into()),
            ("4".into(), "750.000000".into()),
        ]
    );
}
