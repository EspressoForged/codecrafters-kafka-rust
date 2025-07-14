// src/metadata/primitives.rs

//! This module defines the `FromKafkaBytes` trait and provides implementations for
//! Kafka's primitive data types.

use super::error::PrimitiveError;
use bytes::{Buf, Bytes};
use std::ops::Deref;
use uuid::Uuid;

/// A trait for types that can be deserialized from the Kafka protocol format.
pub trait FromKafkaBytes: Sized {
    /// Reads an instance of the type from the buffer.
    fn from_kafka_bytes(buf: &mut Bytes) -> Result<Self, PrimitiveError>;
}

impl FromKafkaBytes for i32 {
    fn from_kafka_bytes(buf: &mut Bytes) -> Result<Self, PrimitiveError> {
        if buf.remaining() < 4 {
            Err(PrimitiveError::InsufficientData)
        } else {
            Ok(buf.get_i32())
        }
    }
}

impl FromKafkaBytes for Uuid {
    fn from_kafka_bytes(buf: &mut Bytes) -> Result<Self, PrimitiveError> {
        if buf.remaining() < 16 {
            return Err(PrimitiveError::InsufficientData);
        }
        let mut arr = [0u8; 16];
        buf.copy_to_slice(&mut arr);
        Ok(Uuid::from_bytes(arr))
    }
}

// --- Primitive Wrapper Types ---

/// Wrapper for a u32 decoded as an `UNSIGNED_VARINT`.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct UnsignedVarint(pub u32);

impl UnsignedVarint {
    pub fn value(&self) -> u32 {
        self.0
    }
}

impl FromKafkaBytes for UnsignedVarint {
    fn from_kafka_bytes(buf: &mut Bytes) -> Result<Self, PrimitiveError> {
        let mut value = 0u32;
        let mut shift = 0;
        let mut bytes_read = 0;
        while buf.has_remaining() {
            let byte = buf.get_u8();
            bytes_read += 1;
            value |= ((byte & 0x7F) as u32) << shift;
            if byte & 0x80 == 0 {
                return Ok(Self(value));
            } else if bytes_read >= 5 {
                return Err(PrimitiveError::VarintTooLong);
            }
            shift += 7;
        }
        Err(PrimitiveError::InsufficientData)
    }
}

/// Wrapper for an i32 decoded as a `VARINT` (zig-zag encoded).
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct Varint(pub i32);

impl FromKafkaBytes for Varint {
    fn from_kafka_bytes(buf: &mut Bytes) -> Result<Self, PrimitiveError> {
        let zigzag = UnsignedVarint::from_kafka_bytes(buf)?;
        let value = (zigzag.0 >> 1) as i32 ^ -((zigzag.0 & 1) as i32);
        Ok(Varint(value))
    }
}

/// Wrapper for a `String` decoded from the `COMPACT_STRING` format.
#[derive(Debug, PartialEq, Eq, Clone, Default)]
pub struct CompactString(pub String);

impl FromKafkaBytes for CompactString {
    fn from_kafka_bytes(buf: &mut Bytes) -> Result<Self, PrimitiveError> {
        let len_plus_one = UnsignedVarint::from_kafka_bytes(buf)?.value();
        if len_plus_one == 0 {
            return Err(PrimitiveError::InvalidCompactLength);
        }
        let len = (len_plus_one - 1) as usize;
        if buf.remaining() < len {
            return Err(PrimitiveError::InsufficientData);
        }
        let str_bytes = buf.copy_to_bytes(len);
        let string =
            String::from_utf8(str_bytes.to_vec()).map_err(|_| PrimitiveError::InvalidUtf8String)?;
        Ok(CompactString(string))
    }
}

impl Deref for CompactString {
    type Target = str;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// A non-nullable sequence of items decoded from the `COMPACT_ARRAY` format.
#[derive(Debug, PartialEq, Eq, Clone, Default)]
pub struct CompactArray<T: FromKafkaBytes>(pub Vec<T>);

impl<T: FromKafkaBytes> CompactArray<T> {
    pub fn value(&self) -> &[T] {
        &self.0
    }
}

impl<T: FromKafkaBytes> FromKafkaBytes for CompactArray<T> {
    fn from_kafka_bytes(buf: &mut Bytes) -> Result<Self, PrimitiveError> {
        let len_plus_one = UnsignedVarint::from_kafka_bytes(buf)?.value();
        if len_plus_one == 0 {
            return Err(PrimitiveError::InvalidCompactLength);
        }
        let len = (len_plus_one - 1) as usize;
        let mut items = Vec::with_capacity(len);
        for _ in 0..len {
            items.push(T::from_kafka_bytes(buf)?);
        }
        Ok(CompactArray(items))
    }
}

impl<T: FromKafkaBytes> Deref for CompactArray<T> {
    type Target = [T];
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
