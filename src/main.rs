// src/main.rs

// #![allow(unused_imports)]
use std::io::{Cursor, Read, Write};

use anyhow::{Context, Result};
use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task;

use crate::protocol::handlers::*;
use crate::protocol::messages::*;

mod metadata;
pub mod protocol;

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
                        // println!("received {} bytes", bytes_read);
                        let mut rdr = Cursor::new(&buffer[..bytes_read]);
                        let request_header = RequestHeaderV2::from(&mut rdr);
                        // println!("{:?}", request_header);
                        // println!("{:?}", rdr);

                        let out_buf = match request_header.request_api_key {
                            API_VERSIONS_REQUEST => {
                                handle_api_versions_request(&request_header, &mut rdr)
                            }
                            DESCRIBE_TOPIC_PARTITIONS_REQUEST => {
                                handle_describe_topic_partitions_request(&request_header, &mut rdr)
                            }
                            FETCH_REQUEST => handle_fetch_request(&request_header, &mut rdr),
                            _ => {
                                unimplemented!()
                            }
                        };
                        let _ = stream.write_all(&out_buf).await;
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
