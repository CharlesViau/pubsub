use super::Error;
use ::relay::QuicTrafficSnapshot;
use std::io;
use std::time::Duration;

#[derive(Debug, Clone, Copy)]
pub struct TrafficSample {
    pub counters: QuicTrafficSnapshot,
    pub elapsed: Duration,
}

pub(crate) const SNAPSHOT_COMMAND: &str = "SNAPSHOT\n";
pub(crate) const ROLE_ARGUMENT: &str = "--server-role";
pub(crate) const MAXIMUM_SNAPSHOTS: usize = 2;
pub(crate) const MAXIMUM_CONTROL_LINE_BYTES: u64 = 128;

pub(super) fn snapshot_limit_reached() -> io::Error {
    invalid_snapshot("both traffic snapshots have already been taken")
}

pub(crate) fn snapshot_line(sample: TrafficSample) -> Result<String, Error> {
    let nanos = u64::try_from(sample.elapsed.as_nanos())?;
    Ok(format!(
        "TRAFFIC {} {} {} {nanos}",
        sample.counters.udp_bytes_sent,
        sample.counters.udp_datagrams_sent,
        sample.counters.connections
    ))
}

pub(crate) fn parse_snapshot(line: &str) -> Result<TrafficSample, Error> {
    let fields: Vec<_> = line.split_whitespace().collect();
    let ["TRAFFIC", bytes, datagrams, connections, nanos] = fields.as_slice() else {
        return Err(invalid_snapshot("the server returned an invalid traffic snapshot").into());
    };
    Ok(TrafficSample {
        counters: QuicTrafficSnapshot {
            udp_bytes_sent: bytes.parse()?,
            udp_datagrams_sent: datagrams.parse()?,
            connections: connections.parse()?,
        },
        elapsed: Duration::from_nanos(nanos.parse()?),
    })
}

pub fn invalid_snapshot(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
