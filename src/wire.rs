// src/wire.rs

//! This module handles the Kafka wire protocol framing.
//!
//! Every Kafka message is sent as a "frame" that consists of a 4-byte size
//! prefix followed by the message payload.

use bytes::{Buf, BufMut, Bytes, BytesMut};

/// The number of bytes used for the message size prefix.
const FRAME_SIZE_PREFIX_BYTES: usize = 4;

/// Frames a message payload into the Kafka wire format.
///
/// This prepends the payload with its size, encoded as a big-endian `i32`.
pub fn frame_message(payload: &Bytes) -> Bytes {
    let len = payload.len() as i32;
    let mut buf = BytesMut::with_capacity(FRAME_SIZE_PREFIX_BYTES + payload.len());
    buf.put_i32(len);
    buf.put_slice(payload);
    buf.freeze()
}

/// Attempts to unframe a single message from a buffer of raw bytes from a stream.
///
/// If a full message frame is available in `buf`, this function returns
/// `Some(message_bytes)`. The `buf` is advanced past this message.
///
/// If `buf` does not yet contain a full message, it returns `None`,
/// indicating that more data is needed from the stream.
///
/// # Returns
/// - `Some(Bytes)`: A complete message frame payload.
/// - `None`: Not enough data in the buffer for a full frame.
pub fn unframe_message(buf: &mut BytesMut) -> Option<Bytes> {
    // Check if we have enough bytes to read the size prefix.
    if buf.len() < FRAME_SIZE_PREFIX_BYTES {
        return None;
    }

    // Read the size prefix without advancing the buffer yet.
    let payload_size = i32::from_be_bytes(buf[..FRAME_SIZE_PREFIX_BYTES].try_into().unwrap());
    let payload_size = payload_size as usize;

    // Check if the full message payload is available in the buffer.
    if buf.len() >= FRAME_SIZE_PREFIX_BYTES + payload_size {
        // Yes, a full frame is available.
        // Advance past the size prefix.
        buf.advance(FRAME_SIZE_PREFIX_BYTES);
        // Split off the message payload.
        Some(buf.split_to(payload_size).freeze())
    } else {
        // No, not enough data yet.
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{Bytes, BytesMut};

    #[test]
    fn test_frame_unframe_roundtrip() {
        let payload = Bytes::from_static(b"hello world");
        let framed = frame_message(&payload);

        let mut read_buf = BytesMut::from(framed.as_ref());
        let unframed = unframe_message(&mut read_buf).unwrap();

        assert_eq!(payload, unframed);
        assert_eq!(read_buf.len(), 0, "Buffer should be empty after unframe");
    }

    #[test]
    fn test_unframe_needs_more_data() {
        // Only 9 bytes, but size prefix says we need 11.
        let partial_frame = Bytes::from_static(&[0, 0, 0, 11, b'h', b'e', b'l', b'l', b'o']);
        let mut read_buf = BytesMut::from(partial_frame.as_ref());

        let result = unframe_message(&mut read_buf);
        assert!(result.is_none());
        assert_eq!(read_buf.len(), 9, "Buffer should not be consumed");
    }

    #[test]
    fn test_unframe_multiple_messages() {
        let payload1 = Bytes::from_static(b"message1");
        let payload2 = Bytes::from_static(b"another_message");

        let mut buf = BytesMut::new();
        buf.extend_from_slice(&frame_message(&payload1));
        buf.extend_from_slice(&frame_message(&payload2));

        let unframed1 = unframe_message(&mut buf).unwrap();
        assert_eq!(payload1, unframed1);

        let unframed2 = unframe_message(&mut buf).unwrap();
        assert_eq!(payload2, unframed2);

        assert_eq!(buf.len(), 0);
    }
}
