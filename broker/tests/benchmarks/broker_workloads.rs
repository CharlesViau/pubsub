mod actor;
mod disconnect;
mod domain;
mod fixtures;
mod measurement;

fn main() {
    eprintln!("Synthetic broker workloads; these results are not an MMO capacity claim.");
    eprintln!(
        "Payload preparation, fixture setup, validation and mailbox draining are outside samples."
    );
    eprintln!("Allocation and destruction performed by the measured operation remain included.");
    eprintln!(
        "Actor samples exclude wire codecs and sockets; roundtrips have one request in flight."
    );
    eprintln!(
        "Burst latency includes a deliberate admission gate and replies observed in submission order."
    );
    eprintln!("Instant-pair baseline is reported separately and is not subtracted.");
    measurement::print_header();
    measurement::timer_baseline();
    domain::run();
    domain::topic_backlog();
    disconnect::run();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(actor::RUNTIME_WORKERS)
        .enable_all()
        .build()
        .expect("the benchmark runtime starts");
    runtime.block_on(actor::run());
}
