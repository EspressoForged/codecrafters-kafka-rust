// // src/protocol/traits.rs

// use crate::protocol::error::KafkaError;
// use bytes::{BufMut, Bytes};

// /// A trait for types that can be deserialized from the Kafka protocol format.
// pub trait KafkaDeserializable: Sized {
//     /// Reads an instance of the type from the buffer.
//     ///
//     /// On success, the buffer is advanced by the number of bytes read.
//     /// On failure, the buffer's position may be indeterminate.
//     fn read(buf: &mut Bytes) -> Result<Self, KafkaError>;
// }

// /// A trait for types that can be serialized into the Kafka protocol format.
// pub trait KafkaSerializable {
//     /// Writes the value to the buffer.
//     ///
//     /// The implementation should append the serialized representation of `self`
//     /// to the provided buffer.
//     fn write(&self, buf: &mut impl BufMut);
// }
