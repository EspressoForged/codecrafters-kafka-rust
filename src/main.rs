// src/main.rs
#![allow(unused_imports)]

use tokio::net::TcpListener;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task;
use anyhow::{Result, Context};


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

                       let buf = [0, 0, 0, 0, 0, 0, 0, 7];
                       let _ = stream.write_all(&buf).await;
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