// src/main.rs

use anyhow::Result;
use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task;

pub mod metadata;
pub mod protocol;
pub mod wire;

use crate::protocol::messages::api_versions::handle_api_versions_request;
use crate::protocol::messages::describe_topic_partitions::handle_describe_topic_partitions_request;
use crate::protocol::messages::fetch::handle_fetch_request;
use crate::protocol::{messages::*, KafkaDeserializable};
use crate::wire::{frame_message, unframe_message};

const FETCH_REQUEST: i16 = 1;
const API_VERSIONS_REQUEST: i16 = 18;
const DESCRIBE_TOPIC_PARTITIONS_REQUEST: i16 = 75;

#[tokio::main]
async fn main() -> Result<()> {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment this block to pass the first stage
    let listener = TcpListener::bind("127.0.0.1:9092").await?;

    loop {
        let (mut stream, addr) = listener.accept().await?;
        println!("accepted new connection from: {}", addr);
        task::spawn(async move {
            let mut buffer = [0u8; 1024];

            loop {
                match stream.read(&mut buffer).await {
                    Ok(0) => {
                        println!("Connection closed by: {:?}", addr);
                        break;
                    }
                    Ok(bytes_read) => {
                        // eprintln!("received {} bytes", bytes_read);
                        let wire_bytes = &buffer[..bytes_read];
                        let mut bytes_mut = BytesMut::new();
                        bytes_mut.extend_from_slice(wire_bytes);
                        let mut msg_bytes = unframe_message(&mut bytes_mut).unwrap();
                        let request_header = RequestHeaderV2::read(&mut msg_bytes).unwrap();
                        // eprintln!("{:?}", request_header);

                        let payload = match request_header.request_api_key {
                            API_VERSIONS_REQUEST => {
                                handle_api_versions_request(&request_header)
                                // frame_message(&payload)
                            }
                            DESCRIBE_TOPIC_PARTITIONS_REQUEST => {
                                handle_describe_topic_partitions_request(
                                    &request_header,
                                    &mut msg_bytes,
                                )
                                // frame_message(&payload)
                            }
                            FETCH_REQUEST => {
                                handle_fetch_request(&request_header, &mut msg_bytes)
                                // frame_message(&payload)
                            }
                            _ => {
                                unimplemented!()
                            }
                        };
                        let _ = stream.write_all(&frame_message(&payload)).await;
                    }
                    Err(e) => {
                        println!("error: {}", e);
                        break;
                    }
                }
            }
        });
    }
}
