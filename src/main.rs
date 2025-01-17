// src/main.rs
#![allow(unused_imports)]

use tokio::net::TcpListener;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task;
use anyhow::{Result, Context};

use std::io::{Cursor, Read, Write};
use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};

pub mod protocol;
use crate::protocol::messages::*;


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
                        println!("received {} bytes", bytes_read);

                        let mut rdr = Cursor::new(&buffer[..bytes_read]);
                        let request_header = RequestHeaderV2::from(&mut rdr);
                        println!("{:?}", request_header);
                        
                        let mut out_buf = Vec::new();
                        match request_header.request_api_key {
                            18 => {
                                let client_sw_version_len = ReadBytesExt::read_i16::<BigEndian>(&mut rdr).unwrap();
                                let client_sw_version_id = if client_sw_version_len >= 0 {
                                    let mut client_sw_version_id_buffer = Vec::new();
                                        for _ in 0..client_sw_version_len {
                                            client_sw_version_id_buffer.push(ReadBytesExt::read_u8(&mut rdr).unwrap());
                                        }
                                    Some(String::from_utf8(client_sw_version_id_buffer).unwrap())
                                } else {
                                    None
                                };
                                println!("{:?}", client_sw_version_id);
                                println!("{:?}", rdr);

                                let mut response = ApiVersionsResponseV4::new(request_header.correlation_id);
                                if request_header.request_api_version > 4 || request_header.request_api_version < 0 {
                                    response.error_code = 35;
                                } else {
                                    response.api_keys.push((18, 0, 4, 0));

                                    response.api_keys.push((75, 0, 0, 0));

                                    response.message_size = (7 * response.api_keys.len() + 12) as i32;
                                }
                                out_buf = Vec::from(response);
                            },
                            _ => {}
                        }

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