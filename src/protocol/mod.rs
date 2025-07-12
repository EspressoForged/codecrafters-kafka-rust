// src/protocol/mod.rs

// Declare the sub-modules that make up the `protocol` module.
pub mod error;
pub mod messages;
pub mod traits;
pub mod types;

/// A test-only module for organizing shared test code.
#[cfg(test)]
pub mod tests;

// Re-export the most important types for convenient access from other parts
// of the crate. This forms the public API of the `protocol` module.
pub use error::KafkaError;
pub use messages::{
    // ApiVersionV4, ApiVersionsRequestV4, ApiVersionsResponseV4,
    DescribeTopicPartitionsRequestV2,
    DescribeTopicPartitionsResponseV2,
    // FetchRequestV16, FetchResponseV16,
    RequestHeaderV2,
    ResponseHeaderV0,
};
pub use traits::{KafkaDeserializable, KafkaSerializable};
pub use types::{
    CompactArray, CompactString, NullableRecords, NullableString, TaggedFields, Varint,
};
