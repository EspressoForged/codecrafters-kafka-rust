// src/protocol/mod.rs

pub mod error;
pub mod messages;
pub mod traits;
pub mod types;

pub use error::KafkaError;
// pub use traits::{KafkaDeserializable, KafkaSerializable};
// pub use types::{
//     CompactArray, CompactString, NullableRecords, NullableString, TaggedFields, Varint,
// };
