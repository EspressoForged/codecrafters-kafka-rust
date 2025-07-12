// src/main.rs

use anyhow::{anyhow, Context, Result};
use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::{
    ApiKey, DescribeTopicPartitionsRequest, FetchRequest, RequestHeader,
};
use kafka_protocol::protocol::Decodable;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task;

pub mod metadata;
pub mod protocol;
pub mod wire;

use crate::protocol::messages::api_versions::handle_api_versions_request;
use crate::protocol::messages::describe_topic_partitions::_handle_describe_topic_partitions_request;
use crate::protocol::messages::fetch::handle_fetch_request;
use crate::wire::{frame_message, unframe_message};

#[tokio::main]
async fn main() -> Result<()> {
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:9092").await?;

    loop {
        let (mut stream, addr) = listener.accept().await?;
        println!("accepted new connection from: {addr}");
        task::spawn(async move {
            let mut buffer = [0u8; 1024];

            loop {
                match stream.read(&mut buffer).await {
                    Ok(0) => {
                        println!("Connection closed by: {addr:?}");
                        break;
                    }
                    Ok(bytes_read) => {
                        let wire_bytes = &buffer[..bytes_read];
                        let mut bytes_mut = BytesMut::new();
                        bytes_mut.extend_from_slice(wire_bytes);
                        if let Some(mut msg_bytes) = unframe_message(&mut bytes_mut) {
                            match handle_request(&mut msg_bytes) {
                                Ok(payload) => {
                                    let _ = stream.write_all(&frame_message(&payload)).await;
                                }
                                Err(e) => {
                                    eprintln!("Error processing request: {e:?}");
                                }
                            }
                        }
                    }
                    Err(e) => {
                        println!("error: {e}");
                        break;
                    }
                }
            }
        });
    }
}

fn handle_request(buf: &mut Bytes) -> Result<Bytes> {
    let header = RequestHeader::decode(buf, 2).context("Failed to decode request header.")?;
    let api_key = ApiKey::try_from(header.request_api_key)
        .map_err(|_| anyhow!("Unknown API Key: {}", header.request_api_key))?;
    match api_key {
        kafka_protocol::messages::ApiKey::ApiVersions => handle_api_versions_request(&header),
        kafka_protocol::messages::ApiKey::Fetch => {
            let request = FetchRequest::decode(buf, header.request_api_version)
                .context("Failed to decode Fetch request body.")?;
            handle_fetch_request(&header, &request)
        }
        kafka_protocol::messages::ApiKey::DescribeTopicPartitions => {
            let request = DescribeTopicPartitionsRequest::decode(buf, header.request_api_version)
                .context("Failed to decode Describe Topic Partitions request body.")?;
            _handle_describe_topic_partitions_request(&header, &request)
        }
        _ => {
            panic!(
                "Unknown API Key: {} should have been caught earlier.",
                header.request_api_key
            )
        }
    }
}
