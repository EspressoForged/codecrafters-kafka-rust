// // src/protocol/types.rs

// use crate::protocol::error::KafkaError;
// use crate::protocol::traits::{KafkaDeserializable, KafkaSerializable};
// use bytes::{Buf, BufMut, Bytes};
// use std::collections::BTreeMap;
// use uuid::Uuid;

// //----------------------------------------------------------------//
// // Primitive Integer Implementations
// //----------------------------------------------------------------//

// /// Macro to implement KafkaSerializable and KafkaDeserializable for primitive integer types.
// macro_rules! impl_kafka_int {
//     ($ty:ty, $size:expr, $put_method:ident, $get_method:ident) => {
//         impl KafkaSerializable for $ty {
//             fn write(&self, buf: &mut impl BufMut) {
//                 buf.$put_method(*self);
//             }
//         }

//         impl KafkaDeserializable for $ty {
//             fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
//                 if buf.remaining() < $size {
//                     return Err(KafkaError::InsufficientData);
//                 }
//                 Ok(buf.$get_method())
//             }
//         }
//     };
// }

// impl_kafka_int!(i8, 1, put_i8, get_i8);
// impl_kafka_int!(i16, 2, put_i16, get_i16);
// impl_kafka_int!(i32, 4, put_i32, get_i32);
// impl_kafka_int!(i64, 8, put_i64, get_i64);
// impl_kafka_int!(u8, 1, put_u8, get_u8);

// //----------------------------------------------------------------//
// // Boolean Implementation
// //----------------------------------------------------------------//

// impl KafkaSerializable for bool {
//     /// Writes a boolean as an `i8` (0 for false, 1 for true).
//     fn write(&self, buf: &mut impl BufMut) {
//         let val: i8 = if *self { 1 } else { 0 };
//         val.write(buf);
//     }
// }

// impl KafkaDeserializable for bool {
//     /// Reads an `i8` as a boolean, returning an error for values other than 0 or 1.
//     fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
//         let val = i8::read(buf)?;
//         match val {
//             0 => Ok(false),
//             1 => Ok(true),
//             other => Err(KafkaError::InvalidBooleanValue(other)),
//         }
//     }
// }

// //----------------------------------------------------------------//
// // VARINT and UNSIGNED_VARINT (for i32/u32)
// //----------------------------------------------------------------//

// /// A wrapper struct to represent a UNSIGNED_VARINT-encoded u32 using zig-zag encoding.
// #[derive(Debug, PartialEq, Eq, Clone, Copy)]
// pub struct UnsignedVarint(pub u32);

// impl KafkaSerializable for UnsignedVarint {
//     fn write(&self, buf: &mut impl BufMut) {
//         let mut value = self.0;
//         while value > 0x7F {
//             buf.put_u8(((value & 0x7F) as u8) | 0x80);
//             value >>= 7;
//         }
//         buf.put_u8((value & 0x7F) as u8);
//     }
// }

// /// Implements UNSIGNED_VARINT deserialization for u32.
// impl KafkaDeserializable for UnsignedVarint {
//     fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
//         let mut value = 0u32;
//         let mut shift = 0;

//         loop {
//             let byte = buf.get_u8();
//             value |= ((byte & 0x7F) as u32) << shift;
//             if byte & 0x80 == 0 {
//                 break;
//             }
//             shift += 7;
//         }
//         Ok(Self(value))
//     }
// }

// /// A wrapper struct to represent a VARINT-encoded i32 using zig-zag encoding.
// #[derive(Debug, PartialEq, Eq, Clone, Copy)]
// pub struct Varint(pub i32);

// impl KafkaSerializable for Varint {
//     fn write(&self, buf: &mut impl BufMut) {
//         let zigzag = (self.0 << 1) ^ (self.0 >> 31);
//         UnsignedVarint(zigzag as u32).write(buf);
//     }
// }

// impl KafkaDeserializable for Varint {
//     fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
//         let zigzag = UnsignedVarint::read(buf)?;
//         let value = (zigzag.0 >> 1) as i32 ^ -((zigzag.0 & 1) as i32);
//         Ok(Varint(value))
//     }
// }

// //----------------------------------------------------------------//
// // UUID Implementation
// //----------------------------------------------------------------//

// impl KafkaSerializable for Uuid {
//     fn write(&self, buf: &mut impl BufMut) {
//         buf.put_slice(self.as_bytes());
//     }
// }

// impl KafkaDeserializable for Uuid {
//     fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
//         if buf.remaining() < 16 {
//             return Err(KafkaError::InsufficientData);
//         }
//         let mut arr = [0u8; 16];
//         buf.copy_to_slice(&mut arr);
//         Ok(Uuid::from_bytes(arr))
//     }
// }

// //----------------------------------------------------------------//
// // STRING Implementations
// //----------------------------------------------------------------//

// /// A wrapper struct for a Kafka COMPACT_STRING (UNSIGNED_VARINT length prefix).
// #[derive(Debug, PartialEq, Eq, Clone, Default)]
// pub struct CompactString(pub String);

// impl KafkaSerializable for CompactString {
//     fn write(&self, buf: &mut impl BufMut) {
//         // Length is stored as an UNSIGNED_VARINT of (actual length + 1).
//         let len = UnsignedVarint(self.0.len() as u32 + 1);
//         len.write(buf);
//         buf.put_slice(self.0.as_bytes());
//     }
// }

// impl KafkaDeserializable for CompactString {
//     fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
//         let len_plus_one = Varint::read(buf)?;
//         if len_plus_one.0 == 0 {
//             return Err(KafkaError::InvalidCompactStringLength);
//         }
//         let len = (len_plus_one.0 - 1) as usize;
//         if buf.remaining() < len {
//             return Err(KafkaError::InsufficientData);
//         }
//         let mut vec = vec![0u8; len];
//         buf.copy_to_slice(&mut vec);
//         String::from_utf8(vec)
//             .map(CompactString)
//             .map_err(KafkaError::from)
//     }
// }

// /// Represents a Kafka NULLABLE_STRING.
// ///
// /// This is a string prefixed by an `i16` length. A length of `-1` indicates
// /// that the string is null. This is represented as an `Option<String>`.
// #[derive(Debug, PartialEq, Eq, Clone, Default)]
// pub struct NullableString(pub Option<String>);

// impl KafkaSerializable for NullableString {
//     fn write(&self, buf: &mut impl BufMut) {
//         match &self.0 {
//             None => {
//                 // For a null string, write -1 as the length.
//                 (-1i16).write(buf);
//             }
//             Some(s) => {
//                 // For a present string, write its length and then the bytes.
//                 (s.len() as i16).write(buf);
//                 buf.put_slice(s.as_bytes());
//             }
//         }
//     }
// }

// impl KafkaDeserializable for NullableString {
//     fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
//         let len = i16::read(buf)?;

//         if len == -1 {
//             // Null string
//             Ok(NullableString(None))
//         } else if len < -1 {
//             // Invalid length
//             Err(KafkaError::InvalidNullableStringLength)
//         } else {
//             // Present string
//             let len = len as usize;
//             if buf.remaining() < len {
//                 return Err(KafkaError::InsufficientData);
//             }
//             let mut vec = vec![0u8; len];
//             buf.copy_to_slice(&mut vec);
//             let s = String::from_utf8(vec).map_err(KafkaError::from)?;
//             Ok(NullableString(Some(s)))
//         }
//     }
// }

// //----------------------------------------------------------------//
// // COMPACT_ARRAY Implementation
// //----------------------------------------------------------------//

// /// A wrapper struct for a generic Kafka COMPACT_ARRAY.
// #[derive(Debug, PartialEq, Eq, Clone, Default)]
// pub struct CompactArray<T: KafkaSerializable + KafkaDeserializable>(pub Vec<T>);

// impl<T> CompactArray<T>
// where
//     T: KafkaSerializable + KafkaDeserializable,
// {
//     pub fn push(&mut self, t: T) {
//         self.0.push(t);
//     }

//     pub fn len(&self) -> usize {
//         self.0.len()
//     }

//     pub fn is_empty(&self) -> bool {
//         self.len() == 0
//     }

//     pub fn inner(&self) -> &[T] {
//         &self.0
//     }
// }

// impl<T> KafkaSerializable for CompactArray<T>
// where
//     T: KafkaSerializable + KafkaDeserializable,
// {
//     fn write(&self, buf: &mut impl BufMut) {
//         // Length is stored as an UNSIGNED_VARINT of (number of elements + 1).
//         let len = UnsignedVarint(1 + self.0.len() as u32);
//         // let len = 1 + self.0.len() as i8;
//         len.write(buf);
//         for item in &self.0 {
//             item.write(buf);
//         }
//     }
// }

// impl<T> KafkaDeserializable for CompactArray<T>
// where
//     T: KafkaSerializable + KafkaDeserializable,
// {
//     fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
//         let len_plus_one = i8::read(buf)?;
//         if len_plus_one == 0 {
//             return Err(KafkaError::InvalidArrayLength);
//         }
//         let len = (len_plus_one - 1) as usize;
//         let mut items = Vec::with_capacity(len);
//         for _ in 0..len {
//             items.push(T::read(buf)?);
//         }
//         Ok(CompactArray(items))
//     }
// }

// //----------------------------------------------------------------//
// // Nullable Records
// //----------------------------------------------------------------//
// impl KafkaDeserializable for Bytes {
//     fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
//         let len = UnsignedVarint::read(buf)?;
//         let len = (len.0 as usize).saturating_sub(1);
//         let bytes = buf.split_to(len);
//         Ok(bytes)
//     }
// }

// impl KafkaSerializable for Bytes {
//     fn write(&self, buf: &mut impl BufMut) {
//         if self.is_empty() {
//             UnsignedVarint(0u32).write(buf);
//         } else {
//             UnsignedVarint(self.len() as u32 + 1).write(buf);
//             buf.put_slice(self);
//         }
//     }
// }

// /// Represents Kafka's NULLABLE_COMPACT_RECORDS type.
// ///
// /// This is a byte array prefixed by its length as an `UNSIGNED_VARINT`.
// /// The protocol specifies the length is stored as `len + 1`, where a value of
// /// `0` indicates `null`. This is represented as an `Option<Bytes>`.
// #[derive(Debug, PartialEq, Eq, Clone, Default)]
// pub struct NullableRecords(pub Option<Bytes>);

// impl KafkaSerializable for NullableRecords {
//     fn write(&self, buf: &mut impl BufMut) {
//         match &self.0 {
//             Some(bytes) => {
//                 UnsignedVarint(1 + bytes.len() as u32).write(buf);
//                 buf.put(bytes.as_ref());
//             }
//             None => UnsignedVarint(0).write(buf),
//         }
//     }
// }

// impl KafkaDeserializable for NullableRecords {
//     fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
//         let len_plus_one = UnsignedVarint::read(buf)?;
//         if len_plus_one.0 == 0 {
//             Ok(NullableRecords(None))
//         } else {
//             let bytes = Bytes::read(buf)?;
//             Ok(NullableRecords(Some(bytes)))
//         }
//     }
// }

// //----------------------------------------------------------------//
// // Tagged Fields
// //----------------------------------------------------------------//

// /// Represents the Tagged Fields section in flexible Kafka messages.
// ///
// /// Tagged fields allow for forward-compatible protocol changes. A client or
// /// broker that doesn't understand a particular tag can read it, store the raw
// /// bytes, and write them back out, preserving the information.
// ///
// /// We use a BTreeMap to store tags in a deterministic, sorted order.
// #[derive(Debug, PartialEq, Eq, Clone, Default)]
// pub struct TaggedFields(pub BTreeMap<u32, Bytes>);

// impl KafkaSerializable for TaggedFields {
//     fn write(&self, buf: &mut impl BufMut) {
//         // Write the number of tagged fields as a varint.
//         UnsignedVarint(self.0.len() as u32).write(buf);

//         // Write each tag.
//         for (tag_id, data) in &self.0 {
//             // Write the tag ID.
//             UnsignedVarint(*tag_id).write(buf);
//             // Write the length of the tag data.
//             UnsignedVarint(data.len() as u32).write(buf);
//             // Write the tag data itself.
//             buf.put_slice(data);
//         }
//     }
// }

// impl KafkaDeserializable for TaggedFields {
//     fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
//         // let num_tags = u32::read(buf)?;
//         let num_tags = i8::read(buf)?;
//         let mut map = BTreeMap::new();

//         for _ in 0..num_tags {
//             let tag_id = UnsignedVarint::read(buf)?.0;
//             let data_len = UnsignedVarint::read(buf)?.0 as usize;

//             if buf.remaining() < data_len {
//                 return Err(KafkaError::InsufficientData);
//             }

//             let data = buf.split_to(data_len);
//             map.insert(tag_id, data);
//         }

//         Ok(TaggedFields(map))
//     }
// }
