use std::num::NonZeroUsize;

const COMMAND_CAPACITY: NonZeroUsize = NonZeroUsize::new(256).unwrap();

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut running = broker::start(COMMAND_CAPACITY);
    println!("Broker task running. Press Ctrl+C to stop.");

    tokio::select! {
        result = running.wait() => {
            result?;
        }
        signal = tokio::signal::ctrl_c() => {
            running.shutdown().await?;
            signal?;
        }
    }
    Ok(())
}
