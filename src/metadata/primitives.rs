// src/metadata/primitives.rs

use std::ops::Deref;

use bytes::{Buf, Bytes};
// use thiserror::Error;
use uuid::Uuid;

use crate::protocol::error::KafkaError;

// #[derive(Error, Debug, PartialEq, Eq)]
// pub enum PrimitiveError {
//     /// Not enough bytes were available in the buffer to read a complete value.
//     #[error("not enough bytes in buffer to read value")]
//     InsufficientData,

//     /// A `VARINT` or `UNSIGNED_VARINT` was detected to be longer than the
//     /// maximum of 5 bytes that is allowed for a 32-bit value.
//     #[error("varint is too long, it exceeds the maximum size")]
//     VarintTooLong,

//     /// A non-nullable `COMPACT_ARRAY` had a length of 0, which is reserved for
//     /// nullable compact arrays to indicate `null`.
//     #[error("invalid length for a non-nullable array (length was 0)")]
//     InvalidArrayLength,

//     /// The bytes representing a string were not valid UTF-8.
//     #[error("data is not valid UTF-8")]
//     InvalidUtf8String,    
// }

/// A trait for types that can be deserialized from the Kafka protocol format.
pub trait _KafkaDeserializable: Sized {
    /// Reads an instance of the type from the buffer.
    ///
    /// On success, the buffer is advanced by the number of bytes read.
    /// On failure, the buffer's position may be indeterminate.
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError>;
}

/// Implementation of XXXX for Uuid
impl _KafkaDeserializable for Uuid {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        if buf.remaining() < 16 {
            return Err(KafkaError::InsufficientData);
        }
        let mut arr = [0u8; 16];
        buf.copy_to_slice(&mut arr);
        Ok(Uuid::from_bytes(arr))
    }
}

impl _KafkaDeserializable for i32 {
    /// Decodes a big-endian 4-byte signed integer.
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        if buf.remaining() < 4 {
            Err(KafkaError::InsufficientData)
        } else {
            Ok(buf.get_i32())
        }
    }
}

/// Wrapper struct for an u32 varint.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct _UnsignedVarint(pub u32);

impl _UnsignedVarint {
    pub fn value(&self) -> &u32 {
        &self.0
    }
}

/// Implements UNSIGNED_VARINT deserialization for u32.
impl _KafkaDeserializable for _UnsignedVarint {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        let mut value = 0u32;
        let mut shift = 0;

        loop {
            let byte = buf.get_u8();
            value |= ((byte & 0x7F) as u32) << shift;
            if byte & 0x80 == 0 {
                break;
            }
            shift += 7;
        }
        Ok(Self(value))
    }
}

impl Deref for _UnsignedVarint {
    type Target = u32;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Wrapper struct for an i32 varint.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct _Varint(pub i32);

/// Implements VARINT deserialization for i32 using zig-zag encoding.
impl _KafkaDeserializable for _Varint {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        let zigzag = _UnsignedVarint::read(buf)?;
        let value = (zigzag.0 >> 1) as i32 ^ -((zigzag.0 & 1) as i32);
        Ok(_Varint(value))
    }
}

impl Deref for _Varint {
    type Target = i32;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Default)]
pub struct _CompactString(pub String);

impl _KafkaDeserializable for _CompactString {
    /// Decodes a `COMPACT_STRING`.
    ///
    /// The length is encoded as `len + 1` using an `UnsignedVarint`, followed by the UTF-8 bytes.
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        let len_plus_one = *_UnsignedVarint::read(buf)?.value();
        if len_plus_one == 0 {
            return Err(KafkaError::InvalidArrayLength); // Or handle as null if needed
        }
        let len = (len_plus_one - 1) as usize;
        if buf.remaining() < len {
            return Err(KafkaError::InsufficientData);
        }
        let str_bytes = buf.copy_to_bytes(len);
        let string = String::from_utf8(str_bytes.to_vec())
            // .map_err(|_| KafkaError::InvalidUtf8String)?;
            .map_err(|_| KafkaError::InvalidCompactStringLength)?;  // Placeholder error.
        Ok(_CompactString(string))
    }
}

/// Allows a `&_CompactString` to be used where a `&str` is expected.
impl Deref for _CompactString {
    type Target = str;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// A sequence of items, decoded from a compact format.
///
/// This represents a non-nullable array. The length is encoded as `len + 1`
/// using an [`UnsignedVarint`], followed by the elements.
#[derive(Debug, PartialEq, Eq, Clone, Default)]
pub struct _CompactArray<T: _KafkaDeserializable>(pub Vec<T>);

impl<T> _CompactArray<T>
where
    T: _KafkaDeserializable,
{
    /// Appends an element to the back of the array.
    pub fn push(&mut self, t: T) {
        self.0.push(t);
    }

    /// Returns the number of elements in the array.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns `true` if the array contains no elements.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<T> Deref for _CompactArray<T>
where
    T: _KafkaDeserializable {
    type Target = [T];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> _KafkaDeserializable for _CompactArray<T>
where
    T: _KafkaDeserializable,
{
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        let len_plus_one = *_UnsignedVarint::read(buf)?.value();
        if len_plus_one == 0 {
            return Err(KafkaError::InvalidArrayLength);
        }
        let len = (len_plus_one - 1) as usize;
        let mut items = Vec::with_capacity(len);
        for _ in 0..len {
            items.push(T::read(buf)?);
        }
        Ok(_CompactArray(items))
    }
}
