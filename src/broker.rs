// src/broker.rs

//! This module defines the Broker service, which is the main entry point for
//! running the Kafka server.

use crate::protocol::messages::api_versions::handle_api_versions_request;
use crate::protocol::messages::describe_topic_partitions::handle_describe_topic_partitions_request;
use crate::protocol::messages::fetch::handle_fetch_request;
use crate::transport::Connection;
use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use kafka_protocol::messages::{
    ApiKey, DescribeTopicPartitionsRequest, FetchRequest, RequestHeader,
};
use kafka_protocol::protocol::Decodable;
use tokio::net::{TcpListener, TcpStream};

/// The Broker service, responsible for listening for connections and handling requests.
pub struct Broker {
    address: String,
}

impl Broker {
    /// Creates a new Broker.
    ///
    /// # Arguments
    ///
    /// * `address` - The address to bind the TCP listener to, e.g., "127.0.0.1:9092".
    pub fn new(address: String) -> Self {
        Self { address }
    }

    /// Starts the broker's main loop, listening for and handling incoming connections.
    ///
    /// This function will run indefinitely, accepting new TCP connections and spawning
    /// a new asynchronous task to handle each one.
    pub async fn run(&self) -> Result<()> {
        let listener = TcpListener::bind(&self.address).await?;
        println!("Broker listening on {}", self.address);

        loop {
            let (stream, addr) = listener.accept().await?;
            println!("Accepted new connection from: {addr}");

            // Spawn a new task to handle each connection concurrently.
            tokio::spawn(async move {
                if let Err(e) = handle_connection(stream).await {
                    eprintln!("Error handling connection from {addr}: {e:?}");
                }
            });
        }
    }
}

/// Manages the full lifecycle of a single client TCP connection.
///
/// It uses a `transport::Connection` to abstract away the details of message framing,
/// allowing it to read and write whole Kafka messages.
async fn handle_connection(stream: TcpStream) -> Result<()> {
    // Create a new Connection, which handles the framing of messages.
    let mut connection = Connection::new(stream);

    // Read frames in a loop until the client closes the connection.
    while let Some(mut msg_bytes) = connection.read_frame().await? {
        match handle_request(&mut msg_bytes) {
            Ok(payload) => {
                // Write the response frame back to the client.
                connection.write_frame(&payload).await?;
            }
            Err(e) => {
                // Log errors but don't terminate the connection, allowing for more requests.
                eprintln!("Error processing request: {e:?}");
            }
        }
    }

    Ok(())
}

/// Decodes the request header and dispatches the request to the appropriate handler.
///
/// This function acts as the central router for all incoming Kafka API requests.
fn handle_request(buf: &mut Bytes) -> Result<Bytes> {
    // All requests are prefixed with a generic header. We decode this first
    // to determine the API key and version.
    let header = RequestHeader::decode(buf, 2).context("Failed to decode request header.")?;
    let api_key = ApiKey::try_from(header.request_api_key)
        .map_err(|_| anyhow!("Unknown API Key: {}", header.request_api_key))?;

    // Route the request to the correct handler based on the API key.
    match api_key {
        ApiKey::ApiVersions => handle_api_versions_request(&header),
        ApiKey::Fetch => {
            let request = FetchRequest::decode(buf, header.request_api_version)
                .context("Failed to decode Fetch request body.")?;
            handle_fetch_request(&header, &request)
        }
        ApiKey::DescribeTopicPartitions => {
            let request = DescribeTopicPartitionsRequest::decode(buf, header.request_api_version)
                .context("Failed to decode Describe Topic Partitions request body.")?;
            handle_describe_topic_partitions_request(&header, &request)
        }
        _ => Err(anyhow!("Unsupported API Key: {}", header.request_api_key)),
    }
}
