// src/protocol/types.rs

use crate::protocol::error::KafkaError;
use crate::protocol::traits::{KafkaDeserializable, KafkaSerializable};
use bytes::{Buf, BufMut, Bytes};
use std::collections::BTreeMap;
use uuid::Uuid;

//----------------------------------------------------------------//
// Primitive Integer Implementations
//----------------------------------------------------------------//

/// Macro to implement KafkaSerializable and KafkaDeserializable for primitive integer types.
macro_rules! impl_kafka_int {
    ($ty:ty, $size:expr, $put_method:ident, $get_method:ident) => {
        impl KafkaSerializable for $ty {
            fn write(&self, buf: &mut impl BufMut) {
                buf.$put_method(*self);
            }
        }

        impl KafkaDeserializable for $ty {
            fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
                if buf.remaining() < $size {
                    return Err(KafkaError::InsufficientData);
                }
                Ok(buf.$get_method())
            }
        }
    };
}

impl_kafka_int!(i8, 1, put_i8, get_i8);
impl_kafka_int!(i16, 2, put_i16, get_i16);
impl_kafka_int!(i32, 4, put_i32, get_i32);
impl_kafka_int!(i64, 8, put_i64, get_i64);
impl_kafka_int!(u8, 1, put_u8, get_u8);

//----------------------------------------------------------------//
// Boolean Implementation
//----------------------------------------------------------------//

impl KafkaSerializable for bool {
    /// Writes a boolean as an `i8` (0 for false, 1 for true).
    fn write(&self, buf: &mut impl BufMut) {
        let val: i8 = if *self { 1 } else { 0 };
        val.write(buf);
    }
}

impl KafkaDeserializable for bool {
    /// Reads an `i8` as a boolean, returning an error for values other than 0 or 1.
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        let val = i8::read(buf)?;
        match val {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(KafkaError::InvalidBooleanValue(other)),
        }
    }
}

//----------------------------------------------------------------//
// VARINT and UNSIGNED_VARINT (for i32/u32)
//----------------------------------------------------------------//

/// A wrapper struct to represent a UNSIGNED_VARINT-encoded u32 using zig-zag encoding.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct UnsignedVarint(pub u32);

impl KafkaSerializable for UnsignedVarint {
    fn write(&self, buf: &mut impl BufMut) {
        let mut value = self.0;
        while value > 0x7F {
            buf.put_u8(((value & 0x7F) as u8) | 0x80);
            value >>= 7;
        }
        buf.put_u8((value & 0x7F) as u8);
    }
}

/// Implements UNSIGNED_VARINT deserialization for u32.
impl KafkaDeserializable for UnsignedVarint {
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

/// A wrapper struct to represent a VARINT-encoded i32 using zig-zag encoding.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct Varint(pub i32);

impl KafkaSerializable for Varint {
    fn write(&self, buf: &mut impl BufMut) {
        // Zig-zag encoding maps signed integers to unsigned integers.
        let zigzag = (self.0 << 1) ^ (self.0 >> 31);
        // The resulting unsigned integer is then varint-encoded.
        UnsignedVarint(zigzag as u32).write(buf);
    }
}

impl KafkaDeserializable for Varint {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        let zigzag = UnsignedVarint::read(buf)?;
        // Zig-zag decoding maps the unsigned integer back to a signed one.
        let value = (zigzag.0 >> 1) as i32 ^ -((zigzag.0 & 1) as i32);
        Ok(Varint(value))
    }
}

//----------------------------------------------------------------//
// UUID Implementation
//----------------------------------------------------------------//

impl KafkaSerializable for Uuid {
    fn write(&self, buf: &mut impl BufMut) {
        buf.put_slice(self.as_bytes());
    }
}

impl KafkaDeserializable for Uuid {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        if buf.remaining() < 16 {
            return Err(KafkaError::InsufficientData);
        }
        let mut arr = [0u8; 16];
        buf.copy_to_slice(&mut arr);
        Ok(Uuid::from_bytes(arr))
    }
}

//----------------------------------------------------------------//
// STRING Implementations
//----------------------------------------------------------------//

// /// Represents a standard Kafka STRING (i16 length prefix, non-nullable).
// ///
// /// This is a string prefixed by an `i16` length. This is represented as
// /// a `String`.
// #[derive(Debug, PartialEq, Eq, Clone, Default)]
// pub struct KafkaString(pub String);

// impl KafkaSerializable for KafkaString {
//     fn write(&self, buf: &mut impl BufMut) {
//         (self.0.len() as i16).write(buf);
//         buf.put_slice(self.0.as_bytes());
//     }
// }

// impl KafkaDeserializable for KafkaString {
//     fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
//         let len = i16::read(buf)?;
//         if len < 0 {
//             return Err(KafkaError::InvalidStringLength);
//         }
//         let len = len as usize;
//         if buf.remaining() < len {
//             return Err(KafkaError::InsufficientData);
//         }
//         let mut vec = vec![0u8; len];
//         buf.copy_to_slice(&mut vec);
//         Ok(KafkaString(String::from_utf8(vec)?))
//     }
// }

/// A wrapper struct for a Kafka COMPACT_STRING (UNSIGNED_VARINT length prefix).
#[derive(Debug, PartialEq, Eq, Clone, Default)]
pub struct CompactString(pub String);

impl KafkaSerializable for CompactString {
    fn write(&self, buf: &mut impl BufMut) {
        // Length is stored as an UNSIGNED_VARINT of (actual length + 1).
        let len = UnsignedVarint(self.0.len() as u32 + 1);
        len.write(buf);
        buf.put_slice(self.0.as_bytes());
    }
}

impl KafkaDeserializable for CompactString {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        let len_plus_one = Varint::read(buf)?;
        eprintln!("CS-> len_plus_one: {}", len_plus_one.0);
        if len_plus_one.0 == 0 {
            return Err(KafkaError::InvalidCompactStringLength);
        }
        let len = (len_plus_one.0 - 1) as usize;
        if buf.remaining() < len {
            return Err(KafkaError::InsufficientData);
        }
        let mut vec = vec![0u8; len];
        buf.copy_to_slice(&mut vec);
        String::from_utf8(vec)
            .map(CompactString)
            .map_err(KafkaError::from)
    }
}

/// Represents a Kafka NULLABLE_STRING.
///
/// This is a string prefixed by an `i16` length. A length of `-1` indicates
/// that the string is null. This is represented as an `Option<String>`.
#[derive(Debug, PartialEq, Eq, Clone, Default)]
pub struct NullableString(pub Option<String>);

impl KafkaSerializable for NullableString {
    fn write(&self, buf: &mut impl BufMut) {
        match &self.0 {
            None => {
                // For a null string, write -1 as the length.
                (-1i16).write(buf);
            }
            Some(s) => {
                // For a present string, write its length and then the bytes.
                (s.len() as i16).write(buf);
                buf.put_slice(s.as_bytes());
            }
        }
    }
}

impl KafkaDeserializable for NullableString {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        let len = i16::read(buf)?;

        if len == -1 {
            // Null string
            Ok(NullableString(None))
        } else if len < -1 {
            // Invalid length
            Err(KafkaError::InvalidNullableStringLength)
        } else {
            // Present string
            let len = len as usize;
            if buf.remaining() < len {
                return Err(KafkaError::InsufficientData);
            }
            let mut vec = vec![0u8; len];
            buf.copy_to_slice(&mut vec);
            let s = String::from_utf8(vec).map_err(KafkaError::from)?;
            Ok(NullableString(Some(s)))
        }
    }
}

//----------------------------------------------------------------//
// COMPACT_ARRAY Implementation
//----------------------------------------------------------------//

/// A wrapper struct for a generic Kafka COMPACT_ARRAY.
#[derive(Debug, PartialEq, Eq, Clone, Default)]
pub struct CompactArray<T: KafkaSerializable + KafkaDeserializable>(pub Vec<T>);

impl<T> CompactArray<T>
where
    T: KafkaSerializable + KafkaDeserializable,
{
    pub fn push(&mut self, t: T) {
        self.0.push(t);
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }
}

impl<T> KafkaSerializable for CompactArray<T>
where
    T: KafkaSerializable + KafkaDeserializable,
{
    fn write(&self, buf: &mut impl BufMut) {
        // Length is stored as an UNSIGNED_VARINT of (number of elements + 1).
        let len = UnsignedVarint(1 + self.0.len() as u32);
        // let len = 1 + self.0.len() as i8;
        len.write(buf);
        for item in &self.0 {
            item.write(buf);
        }
    }
}

impl<T> KafkaDeserializable for CompactArray<T>
where
    T: KafkaSerializable + KafkaDeserializable,
{
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        let len_plus_one = i8::read(buf)?;
        if len_plus_one == 0 {
            return Err(KafkaError::InvalidArrayLength);
        }
        let len = (len_plus_one - 1) as usize;
        let mut items = Vec::with_capacity(len);
        for _ in 0..len {
            items.push(T::read(buf)?);
        }
        Ok(CompactArray(items))
    }
}

//----------------------------------------------------------------//
// Nullable Records
//----------------------------------------------------------------//
impl KafkaDeserializable for Bytes {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        let len = UnsignedVarint::read(buf)?;
        let len = (len.0 as usize).saturating_sub(1);
        let bytes = buf.split_to(len);
        Ok(bytes)
    }
}

impl KafkaSerializable for Bytes {
    fn write(&self, buf: &mut impl BufMut) {
        if self.len() == 0 {
            UnsignedVarint(0u32).write(buf);
        } else {
            UnsignedVarint(self.len() as u32 + 1).write(buf);
            buf.put_slice(self);
        }
    }
}

/// Represents Kafka's NULLABLE_COMPACT_RECORDS type.
///
/// This is a byte array prefixed by its length as an `UNSIGNED_VARINT`.
/// The protocol specifies the length is stored as `len + 1`, where a value of
/// `0` indicates `null`. This is represented as an `Option<Bytes>`.
#[derive(Debug, PartialEq, Eq, Clone, Default)]
pub struct NullableRecords(pub Vec<Bytes>);

impl KafkaSerializable for NullableRecords {    
    fn write(&self, buf: &mut impl BufMut) {
        if self.0.len() == 0 {
            UnsignedVarint(0u32).write(buf);
        } else {
            UnsignedVarint(self.0.len() as u32 + 1);
            for bytes in &self.0 {
                bytes.write(buf);
            }
        }
        // match &self.0 {
        //     None => {
        //         // For null records, write a varint 0.
        //         UnsignedVarint(0u32).write(buf);
        //     }
        //     Some(b) => {
        //         // For present records, write length + 1.
        //         UnsignedVarint(b.len() as u32 + 1).write(buf);
        //         buf.put_slice(b);
        //     }
        // }
    }
}

impl KafkaDeserializable for NullableRecords {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        let len_plus_one = UnsignedVarint::read(buf)?;
        if len_plus_one.0 == 0 {
            // Null records
            Ok(NullableRecords(Vec::new()))
        } else {
            let mut records = Vec::new();
            for _ in 1..len_plus_one.0 {
                let bytes = Bytes::read(buf)?;
                records.push(bytes);
            }
            // let len = (len_plus_one.0 - 1) as usize;
            // if buf.remaining() < len {
            //     return Err(KafkaError::InsufficientData);
            // }
            // let data = buf.split_to(len);
            Ok(NullableRecords(records))
        }
    }
}

//----------------------------------------------------------------//
// Tagged Fields
//----------------------------------------------------------------//

/// Represents the Tagged Fields section in flexible Kafka messages.
///
/// Tagged fields allow for forward-compatible protocol changes. A client or
/// broker that doesn't understand a particular tag can read it, store the raw
/// bytes, and write them back out, preserving the information.
///
/// We use a BTreeMap to store tags in a deterministic, sorted order.
#[derive(Debug, PartialEq, Eq, Clone, Default)]
pub struct TaggedFields(pub BTreeMap<u32, Bytes>);

impl KafkaSerializable for TaggedFields {
    fn write(&self, buf: &mut impl BufMut) {
        // Write the number of tagged fields as a varint.
        UnsignedVarint(self.0.len() as u32).write(buf);

        // Write each tag.
        for (tag_id, data) in &self.0 {
            // Write the tag ID.
            UnsignedVarint(*tag_id).write(buf);
            // Write the length of the tag data.
            UnsignedVarint(data.len() as u32).write(buf);
            // Write the tag data itself.
            buf.put_slice(data);
        }
    }
}

impl KafkaDeserializable for TaggedFields {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        // let num_tags = u32::read(buf)?;
        let num_tags = i8::read(buf)?;
        let mut map = BTreeMap::new();

        for _ in 0..num_tags {
            let tag_id = UnsignedVarint::read(buf)?.0;
            let data_len = UnsignedVarint::read(buf)?.0 as usize;

            if buf.remaining() < data_len {
                return Err(KafkaError::InsufficientData);
            }

            let data = buf.split_to(data_len);
            map.insert(tag_id, data);
        }

        Ok(TaggedFields(map))
    }
}

// #[cfg(test)]
// mod tests {
//     // Import the types defined in the parent module (this file).
//     use super::{
//         CompactArray, CompactString, KafkaDeserializable, NullableString, TaggedFields, Varint,
//     };
//     // Import the shared test helper function.
//     use crate::protocol::tests::helpers::round_trip;
//     // Import other necessary items for testing.
//     use crate::protocol::error::KafkaError;
//     use crate::protocol::RequestHeaderV2;
//     use bytes::{Bytes, BytesMut};
//     use std::collections::BTreeMap;
//     use uuid::Uuid;

//     #[test]
//     fn test_round_trip_primitives() {
//         round_trip(123i16);
//         round_trip(-456i16);
//         round_trip(123456i32);
//         round_trip(-789012i32);
//         round_trip(1234567890123i64);
//         round_trip(-4567890123456i64);
//         round_trip(255u8);
//     }

//     #[test]
//     fn test_round_trip_varint() {
//         round_trip(Varint(0));
//         round_trip(Varint(127));
//         round_trip(Varint(-64));
//         round_trip(Varint(i32::MAX));
//         round_trip(Varint(i32::MIN));
//     }

//     #[test]
//     fn test_round_trip_uuid() {
//         round_trip(Uuid::new_v4());
//     }

//     #[test]
//     fn test_round_trip_string() {
//         round_trip("hello world".to_string());
//         round_trip("".to_string());
//     }

//     #[test]
//     fn test_round_trip_nullable_string() {
//         round_trip(NullableString(Some("hello nullable".to_string())));
//         round_trip(NullableString(Some("".to_string())));
//         round_trip(NullableString(None));
//     }

//     #[test]
//     fn test_round_trip_compact_string() {
//         round_trip(CompactString("hello compact world".to_string()));
//         round_trip(CompactString("".to_string()));
//     }

//     #[test]
//     fn test_round_trip_compact_array() {
//         // Array of i32
//         let arr = CompactArray(vec![10, -20, 300, -4000, 50000]);
//         round_trip(arr);

//         // Array of CompactStrings
//         let str_arr = CompactArray(vec![
//             CompactString("hello".to_string()),
//             CompactString("kafka".to_string()),
//             CompactString("rust".to_string()),
//         ]);
//         round_trip(str_arr);

//         // Empty array
//         let empty_arr: CompactArray<i32> = CompactArray(vec![]);
//         round_trip(empty_arr);
//     }

//     #[test]
//     fn test_round_trip_tagged_fields() {
//         // Test with no tags
//         let empty_tags = TaggedFields::default();
//         round_trip(empty_tags);

//         // Test with some tags
//         let mut tags = BTreeMap::new();
//         tags.insert(0, Bytes::from_static(b"value for tag 0"));
//         tags.insert(15, Bytes::from_static(&[0, 1, 2, 3])); // Higher tag ID
//         tags.insert(3, Bytes::new()); // Empty value
//         let populated_tags = TaggedFields(tags);
//         round_trip(populated_tags);
//     }

//     #[test]
//     fn test_insufficient_data() {
//         // Create a buffer that is too small to read an i32.
//         let mut buf = Bytes::from_static(&[0x01, 0x02, 0x03]);
//         let result = i32::read(&mut buf);

//         // Assert that we get the correct error.
//         assert_eq!(result, Err(KafkaError::InsufficientData));

//         // Assert that the buffer was not consumed on error.
//         assert_eq!(buf.len(), 3);
//     }

//     #[test]
//     fn test_fetch_request_parse() {
//         // Correlation id: 1543822728
//         let wire_bytes: [u8; 52] = [
//             00, 00, 00, 30, 00, 01, 00, 10, 0x5c, 04, 0xdd, 88, 00, 0x0c, 0x6b, 61, 66, 0x6b, 61,
//             0x2d, 74, 65, 73, 74, 65, 72, 00, 00, 00, 01, 0xf4, 00, 00, 00, 01, 03, 20, 00, 00, 00,
//             00, 00, 00, 00, 00, 00, 00, 00, 01, 01, 01, 00,
//         ];
//         let payload = &wire_bytes[4..];
//         let mut payload_bytes_mut = BytesMut::new();
//         payload_bytes_mut.extend_from_slice(payload);
//         let mut payload_bytes = payload_bytes_mut.freeze();
//         let request_header = RequestHeaderV2::read(&mut payload_bytes);
//         eprintln!("rh {:?}", request_header);
//     }
// }
