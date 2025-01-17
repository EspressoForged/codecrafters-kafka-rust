// src/main.rs
#![allow(unused_imports)]

use tokio::net::TcpListener;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task;
use anyhow::{Result, Context};

use std::io::{Cursor, Read, Write};
use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};

#[derive(Clone, Debug)]
pub struct RequestHeaderV2 {
    pub message_size: i32,
    pub request_api_key: i16,
    pub request_api_version: i16,
    pub correlation_id: i32,
    pub client_id: Option<String>,
    // TAG_BUFFER: ???,
}

impl From<&mut Cursor<&[u8]>> for RequestHeaderV2 {
    fn from(rdr: &mut Cursor<&[u8]>) -> Self {
        // let mut rdr = Cursor::new(buf);
        let message_size = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
        let request_api_key = ReadBytesExt::read_i16::<BigEndian>(rdr).unwrap();
        let request_api_version = ReadBytesExt::read_i16::<BigEndian>(rdr).unwrap();
        let correlation_id = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();

        let client_id_len = ReadBytesExt::read_i16::<BigEndian>(rdr).unwrap();
        let client_id = if client_id_len >= 0 {
            let mut client_id_buffer = Vec::new();
                for _ in 0..client_id_len {
                    client_id_buffer.push(ReadBytesExt::read_u8(rdr).unwrap());
                }
            Some(String::from_utf8(client_id_buffer).unwrap())
        } else {
            None
        };

        RequestHeaderV2 {
            message_size,
            request_api_key,
            request_api_version,
            correlation_id,
            client_id,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ApiVersionsResponseV4 {
    pub message_size: i32,
    pub correlation_id: i32,
    pub error_code: i16,
    pub api_keys: Vec<(i16, i16, i16, i8)>,
    pub throttle_time_ms: i32,
}

impl ApiVersionsResponseV4 {
    fn new(correlation_id: i32) -> ApiVersionsResponseV4 {
        ApiVersionsResponseV4 {
            message_size: 0,
            correlation_id,
            error_code: 0,
            api_keys: Vec::new(),
            throttle_time_ms: 0,
        }
    }
}

impl From<ApiVersionsResponseV4> for Vec<u8> {
    fn from(val: ApiVersionsResponseV4) -> Self { 
        let mut output = Vec::new();

        WriteBytesExt::write_i32::<BigEndian>(&mut output, val.message_size).unwrap();
        WriteBytesExt::write_i32::<BigEndian>(&mut output, val.correlation_id).unwrap();
        WriteBytesExt::write_i16::<BigEndian>(&mut output, val.error_code).unwrap();

        WriteBytesExt::write_i8(&mut output, (val.api_keys.len() + 1) as i8).unwrap();   // num api_keys + 1
        for api_key in val.api_keys {
            WriteBytesExt::write_i16::<BigEndian>(&mut output, api_key.0).unwrap();
            WriteBytesExt::write_i16::<BigEndian>(&mut output, api_key.1).unwrap();
            WriteBytesExt::write_i16::<BigEndian>(&mut output, api_key.2).unwrap();
            WriteBytesExt::write_i8(&mut output, api_key.3).unwrap();    // TAG_BUFFER length
        }
        WriteBytesExt::write_i32::<BigEndian>(&mut output, val.throttle_time_ms).unwrap();
        WriteBytesExt::write_i8(&mut output, 0).unwrap();    // TAG_BUFFER length

        output
    }
}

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