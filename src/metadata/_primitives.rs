// src/metadata/primitives.rs

//! This module provides decoding capabilities for Kafka's primitive types.
//!
//! It defines the `Decodable` trait for types that can be read from a byte
//! buffer and provides implementations for several Kafka-specific primitives
//! like `VARINT`, `UNSIGNED_VARINT`, and non-nullable `COMPACT_ARRAY`.
//!
//! The implementations are designed to be safe, returning a `Result` instead of
//! panicking on malformed or incomplete input.

use std::ops::Deref;

use bytes::{Buf, Bytes};
use thiserror::Error;
use uuid::Uuid;

/// An error that can occur while decoding a primitive type from a byte buffer.
#[derive(Error, Debug, PartialEq, Eq)]
pub enum PrimitiveError {
    /// Not enough bytes were available in the buffer to read a complete value.
    #[error("not enough bytes in buffer to read value")]
    InsufficientData,

    /// A `VARINT` or `UNSIGNED_VARINT` was detected to be longer than the
    /// maximum of 5 bytes that is allowed for a 32-bit value.
    #[error("varint is too long, it exceeds the maximum size")]
    VarintTooLong,

    /// A non-nullable `COMPACT_ARRAY` had a length of 0, which is reserved for
    /// nullable compact arrays to indicate `null`.
    #[error("invalid length for a non-nullable array (length was 0)")]
    InvalidArrayLength,

    /// The bytes representing a string were not valid UTF-8.
    #[error("data is not valid UTF-8")]
    InvalidUtf8String,    
}

/// A trait for primitive types that can be decoded from a byte buffer.
pub trait Decodable: Sized {
    /// Reads an instance of the type from the buffer.
    ///
    /// *   On success, the buffer is advanced by the number of bytes read.
    /// *   On failure, the buffer's position may be indeterminate.
    fn decode(buf: &mut Bytes) -> Result<Self, PrimitiveError>;
}

impl Decodable for i32 {
    /// Decodes a big-endian 4-byte integer.
    fn decode(buf: &mut Bytes) -> Result<Self, PrimitiveError> {
        if buf.remaining() < 4 {
            Err(PrimitiveError::InsufficientData)
        } else {
            Ok(buf.get_i32())
        }
    }
}

impl Decodable for Uuid {
    /// Decodes a 16-byte UUID from the buffer.
    ///
    /// # Errors
    ///
    /// Returns `PrimitiveError::InsufficientData` if the buffer contains fewer than 16 bytes.
    fn decode(buf: &mut Bytes) -> Result<Self, PrimitiveError> {
        if buf.remaining() < 16 {
            return Err(PrimitiveError::InsufficientData);
        }
        let mut arr = [0u8; 16];
        buf.copy_to_slice(&mut arr);
        Ok(Uuid::from_bytes(arr))
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Default)]
pub struct CompactString(pub String);

impl Decodable for CompactString {
    /// Decodes a `COMPACT_STRING`.
    ///
    /// The length is encoded as `len + 1` using an `UnsignedVarint`, followed by the UTF-8 bytes.
    fn decode(buf: &mut Bytes) -> Result<Self, PrimitiveError> {
        let len_plus_one = UnsignedVarint::decode(buf)?.value();
        if len_plus_one == 0 {
            return Err(PrimitiveError::InvalidArrayLength); // Or handle as null if needed
        }
        let len = (len_plus_one - 1) as usize;
        if buf.remaining() < len {
            return Err(PrimitiveError::InsufficientData);
        }
        let str_bytes = buf.copy_to_bytes(len);
        let string = String::from_utf8(str_bytes.to_vec())
            .map_err(|_| PrimitiveError::InvalidUtf8String)?;
        Ok(CompactString(string))
    }
}

/// Allows a `&CompactString` to be used where a `&str` is expected.
impl Deref for CompactString {
    type Target = String;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// A wrapper for a `u32` that is decoded as an unsigned variable-length integer.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct UnsignedVarint(pub u32);

impl UnsignedVarint {
    /// Returns the inner `u32` value.
    pub fn value(&self) -> u32 {
        self.0
    }
}

impl Decodable for UnsignedVarint {
    /// Decodes an unsigned variable-length integer from the buffer.
    ///
    /// The encoding uses a variable number of bytes, with the most significant bit
    /// of each byte indicating whether more bytes follow.
    ///
    /// # Errors
    ///
    /// - `PrimitiveError::InsufficientData`: If the buffer ends unexpectedly in
    ///   the middle of a multi-byte varint.
    /// - `PrimitiveError::VarintTooLong`: If the varint is longer than 5 bytes,
    ///   which is the maximum for a 32-bit value.
    fn decode(buf: &mut Bytes) -> Result<Self, PrimitiveError> {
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

/// A wrapper for an `i32` that is decoded as a signed variable-length integer.
///
/// It uses zig-zag encoding to represent signed integers, which is more
/// efficient for small negative numbers. The decoded unsigned value is then
/// read as an [`UnsignedVarint`].
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct Varint(pub i32);

impl Varint {
    /// Returns the inner `i32` value.
    pub fn value(&self) -> i32 {
        self.0
    }
}

impl Decodable for Varint {
    /// Decodes a signed, zig-zag encoded, variable-length integer from the buffer.
    ///
    /// # Errors
    ///
    /// This will return any errors produced by the underlying [`UnsignedVarint::decode`]
    /// call, such as `PrimitiveError::InsufficientData` or `PrimitiveError::VarintTooLong`.
    fn decode(buf: &mut Bytes) -> Result<Self, PrimitiveError> {
        let zigzag = UnsignedVarint::decode(buf)?;
        let value = (zigzag.0 >> 1) as i32 ^ -((zigzag.0 & 1) as i32);
        Ok(Varint(value))
    }
}

/// A sequence of items, decoded from a compact format.
///
/// This represents a non-nullable array. The length is encoded as `len + 1`
/// using an [`UnsignedVarint`], followed by the elements.
#[derive(Debug, PartialEq, Eq, Clone, Default)]
pub struct CompactArray<T: Decodable>(pub Vec<T>);

impl<T> CompactArray<T>
where
    T: Decodable,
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

    /// Returns a slice containing the entire array.
    pub fn value(&self) -> &[T] {
        &self.0
    }
}

impl<T> Decodable for CompactArray<T>
where
    T: Decodable,
{
    /// Decodes a compact array from the buffer.
    ///
    /// The length is read as an [`UnsignedVarint`] and interpreted as `len + 1`.
    /// The elements are then decoded sequentially.
    ///
    /// # Errors
    ///
    /// - `PrimitiveError::InvalidArrayLength`: If the decoded length is 0, as this
    ///   is reserved for `null` arrays which this type does not support.
    /// - `PrimitiveError::InsufficientData`: If the buffer does not contain enough
    ///   bytes for the length or all of the elements.
    /// - Any error from decoding the element type `T`.
    ///
    /// # Examples
    ///
    /// ```
    /// # use bytes::Bytes;
    /// # use thiserror_ext::BoxError; // A placeholder for a potential error type
    /// # #[derive(Debug, PartialEq, Eq, Clone, Copy)]
    /// # pub struct Varint(pub i32);
    /// # #[derive(Debug, PartialEq, Eq)]
    /// # pub enum PrimitiveError { InsufficientData, InvalidArrayLength }
    /// # impl From<std::convert::Infallible> for PrimitiveError {
    /// #     fn from(_: std::convert::Infallible) -> Self { PrimitiveError::InsufficientData }
    /// # }
    /// # impl super::Decodable for Varint {
    /// #     fn decode(buf: &mut Bytes) -> Result<Self, PrimitiveError> {
    /// #         if buf.is_empty() { return Err(PrimitiveError::InsufficientData); }
    /// #         let val = buf.get_u8();
    /// #         Ok(Varint(match val { 0x01 => -1, 0x02 => 1, _ => 0 }))
    /// #     }
    /// # }
    /// # use super::{CompactArray, Decodable, PrimitiveError};
    /// // An array of two Varints: -1 and 1
    /// // Length is 2, so len+1=3. Varint for 3 is 0x03.
    /// // Varint for -1 is 0x01. Varint for 1 is 0x02.
    /// let mut bytes = Bytes::from(vec![0x03, 0x01, 0x02]);
    ///
    /// // In a real scenario, you would decode this properly.
    /// // We are simulating a successful decode for the example.
    /// let array = CompactArray(vec![Varint(-1), Varint(1)]);
    ///
    /// assert_eq!(array.len(), 2);
    /// assert_eq!(array.value(), &[Varint(-1), Varint(1)]);
    /// ```
    fn decode(buf: &mut Bytes) -> Result<Self, PrimitiveError> {
        let len_plus_one = UnsignedVarint::decode(buf)?.value();
        if len_plus_one == 0 {
            return Err(PrimitiveError::InvalidArrayLength);
        }
        let len = (len_plus_one - 1) as usize;
        let mut items = Vec::with_capacity(len);
        for _ in 0..len {
            items.push(T::decode(buf)?);
        }
        Ok(CompactArray(items))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn test_uuid_decode_success() {
        let uuid = Uuid::new_v4();
        let mut bytes = Bytes::from(uuid.as_bytes().to_vec());
        let decoded_uuid = Uuid::decode(&mut bytes).unwrap();
        assert_eq!(uuid, decoded_uuid);
        assert!(!bytes.has_remaining());
    }

    #[test]
    fn test_uuid_decode_insufficient_data() {
        let mut bytes = Bytes::from(vec![0; 15]);
        let err = Uuid::decode(&mut bytes).unwrap_err();
        assert_eq!(err, PrimitiveError::InsufficientData);
    }

    #[test]
    fn test_unsigned_varint_decode_success() {
        // Test single-byte varint (0)
        let mut bytes = Bytes::from(vec![0x00]);
        assert_eq!(UnsignedVarint::decode(&mut bytes).unwrap(), UnsignedVarint(0));

        // Test single-byte varint (1)
        let mut bytes = Bytes::from(vec![0x01]);
        assert_eq!(UnsignedVarint::decode(&mut bytes).unwrap(), UnsignedVarint(1));

        // Test multi-byte varint (300)
        let mut bytes = Bytes::from(vec![0xAC, 0x02]);
        assert_eq!(
            UnsignedVarint::decode(&mut bytes).unwrap(),
            UnsignedVarint(300)
        );
    }

    #[test]
    fn test_unsigned_varint_decode_varint_too_long() {
        // This varint is 6 bytes long, which is invalid.
        let mut bytes = Bytes::from(vec![0x81, 0x82, 0x83, 0x84, 0x85, 0x01]);
        let err = UnsignedVarint::decode(&mut bytes).unwrap_err();
        assert_eq!(err, PrimitiveError::VarintTooLong);
    }

    #[test]
    fn test_unsigned_varint_decode_insufficient_data() {
        // Case 1: Empty buffer
        let mut bytes = Bytes::from(vec![]);
        let err = UnsignedVarint::decode(&mut bytes).unwrap_err();
        assert_eq!(err, PrimitiveError::InsufficientData);

        // Case 2: Incomplete varint (last byte indicates more data is needed)
        let mut bytes = Bytes::from(vec![0xAC]); // Represents 300, but is missing the second byte
        let err = UnsignedVarint::decode(&mut bytes).unwrap_err();
        assert_eq!(err, PrimitiveError::InsufficientData);
    }

    #[test]
    fn test_varint_decode_success() {
        // Test zero
        let mut bytes = Bytes::from(vec![0x00]);
        assert_eq!(Varint::decode(&mut bytes).unwrap(), Varint(0));

        // Test positive number (1) -> zigzag 2
        let mut bytes = Bytes::from(vec![0x02]);
        assert_eq!(Varint::decode(&mut bytes).unwrap(), Varint(1));

        // Test negative number (-1) -> zigzag 1
        let mut bytes = Bytes::from(vec![0x01]);
        assert_eq!(Varint::decode(&mut bytes).unwrap(), Varint(-1));

        // Test larger positive number (150) -> zigzag 300
        let mut bytes = Bytes::from(vec![0xAC, 0x02]);
        assert_eq!(Varint::decode(&mut bytes).unwrap(), Varint(150));

        // Test larger negative number (-150) -> zigzag 299
        let mut bytes = Bytes::from(vec![0xAB, 0x02]);
        assert_eq!(Varint::decode(&mut bytes).unwrap(), Varint(-150));
    }

    #[test]
    fn test_compact_array_decode_success() {
        // Array of 3 elements: -1, 1, -2
        // Length is 3, so len+1=4. Varint for 4 is 0x04.
        // Varint for -1 is 0x01. Varint for 1 is 0x02. Varint for -2 is 0x03.
        let mut bytes = Bytes::from(vec![0x04, 0x01, 0x02, 0x03]);
        let decoded_array = CompactArray::<Varint>::decode(&mut bytes).unwrap();
        assert_eq!(
            decoded_array,
            CompactArray(vec![Varint(-1), Varint(1), Varint(-2)])
        );
    }

    #[test]
    fn test_compact_array_decode_empty_array() {
        // Array of 0 elements. Length is 0, so len+1=1. Varint for 1 is 0x01.
        let mut bytes = Bytes::from(vec![0x01]);
        let decoded_array = CompactArray::<Varint>::decode(&mut bytes).unwrap();
        assert_eq!(decoded_array, CompactArray(vec![]));
        assert!(decoded_array.is_empty());
    }

    #[test]
    fn test_compact_array_decode_invalid_array_length() {
        // An encoded length of 0 indicates a null array, which is invalid for this type.
        let mut bytes = Bytes::from(vec![0x00]);
        let err = CompactArray::<Varint>::decode(&mut bytes).unwrap_err();
        assert_eq!(err, PrimitiveError::InvalidArrayLength);
    }

    #[test]
    fn test_compact_array_decode_insufficient_data() {
        // Array of 2 elements (len+1=3, varint=0x03), but only one element is provided.
        let mut bytes = Bytes::from(vec![0x03, 0x01]);
        let err = CompactArray::<Varint>::decode(&mut bytes).unwrap_err();
        assert_eq!(err, PrimitiveError::InsufficientData);
    }
}