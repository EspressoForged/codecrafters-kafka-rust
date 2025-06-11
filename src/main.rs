// src/main.rs
use std::io::Cursor;
use std::net::SocketAddr;

use anyhow::{Context, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task;

use crate::protocol::error::ProtocolError;
use crate::protocol::handlers::*;
use crate::protocol::messages::RequestHeaderV2;
use crate::protocol::traits::Decodable;

mod metadata;
mod protocol;
mod storage;

const FETCH_REQUEST: i16 = 1;
const API_VERSIONS_REQUEST: i16 = 18;
const DESCRIBE_TOPIC_PARTITIONS_REQUEST: i16 = 75;

#[tokio::main]
async fn main() -> Result<()> {
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:9092")
        .await
        .context("Failed to bind to port 9092")?;

    println!("Server listening on 127.0.0.1:9092");

    loop {
        let (stream, addr) = listener.accept().await?;

        task::spawn(async move {
            println!("Accepted new connection from: {}", addr);
            if let Err(e) = handle_connection(stream, addr).await {
                println!("Connection from {} ended with error: {:?}", addr, e);
            }
        });
    }
}

/// Manages the full lifecycle of a single client connection.
async fn handle_connection(mut stream: TcpStream, addr: SocketAddr) -> Result<()> {
    let mut buffer = vec![0; 1024];

    loop {
        let bytes_read = stream
            .read(&mut buffer)
            .await
            .with_context(|| format!("Failed to read from stream for client {}", addr))?;

        if bytes_read == 0 {
            println!("Connection gracefully closed by: {}", addr);
            return Ok(());
        }

        let mut rdr = Cursor::new(&buffer[..bytes_read]);

        let request_header =
            RequestHeaderV2::decode(&mut rdr, 0).context("Failed to decode request header")?;

        let response_result = match request_header.request_api_key {
            API_VERSIONS_REQUEST => handle_api_versions_request(&request_header, &mut rdr),
            DESCRIBE_TOPIC_PARTITIONS_REQUEST => {
                handle_describe_topic_partitions_request(&request_header, &mut rdr)
            }
            FETCH_REQUEST => handle_fetch_request(&request_header, &mut rdr),
            unsupported_key => Err(ProtocolError::UnsupportedApiKey(unsupported_key)),
        };

        match response_result {
            Ok(response_bytes) => {
                stream
                    .write_all(&response_bytes)
                    .await
                    .with_context(|| format!("Failed to write response to client {}", addr))?;
            }
            Err(protocol_error) => {
                return Err(protocol_error)
                    .with_context(|| format!("Error processing request from client {}", addr));
            }
        }
    }
}
