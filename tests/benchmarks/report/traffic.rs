use super::Report;
use crate::traffic::TrafficMeasurement;

type Field = (&'static str, String);

pub(super) fn fields(report: &Report) -> Vec<Field> {
    let traffic = report.traffic.as_ref();
    let mut fields = vec![
        ("bandwidth_counter", "quinn_udp_tx".into()),
        ("bandwidth_scope", "server_outbound_udp_payload".into()),
        (
            "bandwidth_cohort",
            "stable_captured_connections_excluding_churn".into(),
        ),
        (
            "bandwidth_interval",
            "prestart_warmup_measurement_drain_before_cleanup".into(),
        ),
        ("bandwidth_excludes", "udp_ip_link_headers".into()),
        (
            "server_udp_connections",
            value(traffic.map(|sample| sample.setup.connections)),
        ),
        (
            "server_udp_setup_bytes",
            value(traffic.map(|sample| sample.setup.udp_bytes_sent)),
        ),
        (
            "server_udp_setup_datagrams",
            value(traffic.map(|sample| sample.setup.udp_datagrams_sent)),
        ),
    ];
    let verified_deliveries =
        report.deliveries.observed_total + report.unreliable_deliveries.observed_total;
    fields.extend(interval_fields(traffic, verified_deliveries));
    fields
}

pub(super) fn terminal(report: &Report) -> String {
    let scope = "UDP outbound (stable captured cohort; excludes churn connections)";
    let Some(traffic) = &report.traffic else {
        return format!("{scope}: unavailable");
    };
    format!(
        "{scope}:\nSetup counters: {} connections; {} bytes; {} datagrams\nInterval: prestart + warmup + measurement + drain; excludes cleanup and UDP/IP/link headers\n{} bytes; {} datagrams; {:.3} s; {:.3} Mbit/s",
        traffic.setup.connections,
        traffic.setup.udp_bytes_sent,
        traffic.setup.udp_datagrams_sent,
        traffic.udp_bytes_sent,
        traffic.udp_datagrams_sent,
        traffic.elapsed.as_secs_f64(),
        traffic.udp_payload_mbps(),
    )
}

fn interval_fields(traffic: Option<&TrafficMeasurement>, verified_deliveries: u64) -> Vec<Field> {
    vec![
        (
            "server_udp_interval_elapsed_s",
            value(traffic.map(|sample| format!("{:.9}", sample.elapsed.as_secs_f64()))),
        ),
        (
            "server_udp_bytes_sent",
            value(traffic.map(|sample| sample.udp_bytes_sent)),
        ),
        (
            "server_udp_datagrams_sent",
            value(traffic.map(|sample| sample.udp_datagrams_sent)),
        ),
        (
            "server_udp_payload_mbps",
            value(traffic.map(|sample| format!("{:.6}", sample.udp_payload_mbps()))),
        ),
        (
            "bandwidth_verified_deliveries",
            verified_deliveries.to_string(),
        ),
        (
            "server_udp_payload_bytes_per_verified_delivery",
            value(
                traffic
                    .and_then(|sample| sample.bytes_per_delivery(verified_deliveries))
                    .map(|bytes| format!("{bytes:.6}")),
            ),
        ),
    ]
}

fn value(value: Option<impl ToString>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "NA".into())
}
