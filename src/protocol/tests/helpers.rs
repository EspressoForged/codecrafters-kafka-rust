// src/protocol/tests/helpers.rs

//! Shared helper functions for testing serialization and deserialization.

use crate::protocol::traits::{KafkaDeserializable, KafkaSerializable};
use bytes::{Buf, BytesMut};
use std::fmt::Debug;

/// Helper function to test a full serialization and deserialization round-trip.
///
/// It takes a value, serializes it to a buffer, deserializes it back,
/// and then asserts that the initial value equals the decoded value and that
/// the buffer was fully consumed.
pub fn round_trip<T>(val: T)
where
    T: KafkaSerializable + KafkaDeserializable + Debug + PartialEq,
{
    let mut buf = BytesMut::new();
    val.write(&mut buf);

    let mut read_buf = buf.freeze();
    let decoded = T::read(&mut read_buf).unwrap();

    assert_eq!(val, decoded);
    assert_eq!(read_buf.remaining(), 0, "Buffer should be fully consumed");
}
