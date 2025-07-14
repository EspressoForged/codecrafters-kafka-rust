// src/transport/connection.rs

use anyhow::{anyhow, Result};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// A wrapper around a TCP stream that understands Kafka's length-prefixed message framing.
pub struct Connection {
    stream: TcpStream,
    buffer: BytesMut,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            buffer: BytesMut::with_capacity(1024),
        }
    }

    pub async fn read_frame(&mut self) -> Result<Option<Bytes>> {
        loop {
            if let Some(frame) = unframe_message(&mut self.buffer) {
                return Ok(Some(frame));
            }
            if self.stream.read_buf(&mut self.buffer).await? == 0 {
                return if self.buffer.is_empty() {
                    Ok(None)
                } else {
                    Err(anyhow!("Connection reset by peer"))
                };
            }
        }
    }

    pub async fn write_frame(&mut self, bytes: &Bytes) -> Result<()> {
        let framed = frame_message(bytes);
        self.stream.write_all(&framed).await?;
        Ok(())
    }
}

fn frame_message(bytes: &Bytes) -> Bytes {
    let mut buf = BytesMut::new();
    buf.put_i32(bytes.len() as i32);
    buf.put(bytes.clone());
    buf.freeze()
}

fn unframe_message(buf: &mut BytesMut) -> Option<Bytes> {
    if buf.len() < 4 {
        return None;
    }
    let len = i32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
    if buf.len() >= len + 4 {
        buf.advance(4);
        Some(buf.split_to(len).freeze())
    } else {
        None
    }
}
