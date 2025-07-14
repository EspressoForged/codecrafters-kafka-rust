// src/main.rs

//! The main entry point for the Kafka broker application.

use anyhow::Result;

// Declare the top-level modules of the application.
mod broker;
pub mod metadata;
pub mod protocol;
pub mod transport;

use broker::Broker;

#[tokio::main]
async fn main() -> Result<()> {
    println!("Logs from your program will appear here!");

    // Instantiate the Broker service with a specific listening address.
    let broker = Broker::new("127.0.0.1:9092".to_string());

    // Start the broker. This will run indefinitely, listening for and handling
    // client connections until the program is terminated.
    broker.run().await?;

    Ok(())
}
