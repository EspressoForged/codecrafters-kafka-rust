// src/protocol/messages/api_versions.rs

use crate::protocol::error::KafkaError;
use crate::protocol::traits::{KafkaDeserializable, KafkaSerializable};
use crate::protocol::types::{CompactArray, CompactString, TaggedFields};
use crate::protocol::{RequestHeaderV2, ResponseHeaderV0};
use bytes::{BufMut, Bytes, BytesMut};

//======================================================================//
//  ApiVersionsRequest V4
//======================================================================//

#[derive(Debug, PartialEq)]
pub struct ApiVersionsRequestV4 {
    /// The name of the client.
    pub client_software_name: CompactString,
    /// The version of the client.
    pub client_software_version: CompactString,
    /// The tagged fields. For v4, this is typically empty but must be handled.
    pub tagged_fields: TaggedFields,
}

impl KafkaSerializable for ApiVersionsRequestV4 {
    fn write(&self, buf: &mut impl BufMut) {
        self.client_software_name.write(buf);
        self.client_software_version.write(buf);
        self.tagged_fields.write(buf);
    }
}

impl KafkaDeserializable for ApiVersionsRequestV4 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            client_software_name: CompactString::read(buf)?,
            client_software_version: CompactString::read(buf)?,
            tagged_fields: TaggedFields::read(buf)?,
        })
    }
}

//======================================================================//
//  ApiVersionsResponse V4
//======================================================================//

/// Part of the `ApiVersionsResponseV4`, represents a single supported API.
#[derive(Debug, PartialEq, Clone, Default)]
pub struct ApiVersionV4 {
    /// The API key.
    pub api_key: i16,
    /// The minimum supported version, inclusive.
    pub min_version: i16,
    /// The maximum supported version, inclusive.
    pub max_version: i16,
    /// The tagged fields. For v4, this is typically empty but must be handled.
    pub tagged_fields: TaggedFields,
}

impl KafkaSerializable for ApiVersionV4 {
    fn write(&self, buf: &mut impl BufMut) {
        self.api_key.write(buf);
        self.min_version.write(buf);
        self.max_version.write(buf);
        self.tagged_fields.write(buf);
    }
}

impl KafkaDeserializable for ApiVersionV4 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            api_key: i16::read(buf)?,
            min_version: i16::read(buf)?,
            max_version: i16::read(buf)?,
            tagged_fields: TaggedFields::read(buf)?,
        })
    }
}

#[derive(Debug, PartialEq)]
pub struct ApiVersionsResponseV4 {
    /// The top-level error code.
    pub error_code: i16,
    /// The APIs supported by the broker.
    pub api_keys: CompactArray<ApiVersionV4>,
    /// The duration in milliseconds for which the request was throttled.
    pub throttle_time_ms: i32,
    /// The tagged fields. For v4, this is typically empty but must be handled.
    pub tagged_fields: TaggedFields,
}

impl KafkaSerializable for ApiVersionsResponseV4 {
    fn write(&self, buf: &mut impl BufMut) {
        self.error_code.write(buf);
        self.api_keys.write(buf);
        self.throttle_time_ms.write(buf);
        self.tagged_fields.write(buf);
    }
}

impl KafkaDeserializable for ApiVersionsResponseV4 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            error_code: i16::read(buf)?,
            api_keys: CompactArray::<ApiVersionV4>::read(buf)?,
            throttle_time_ms: i32::read(buf)?,
            tagged_fields: TaggedFields::read(buf)?,
        })
    }
}

pub fn handle_api_versions_request(request_header: &RequestHeaderV2) -> Bytes {
    let error_code = if request_header.request_api_version == 4 {
        0
    } else {
        35
    };
    let mut api_keys = CompactArray::default();
    let api = ApiVersionV4 {
        api_key: 18,
        min_version: 0,
        max_version: 4,
        tagged_fields: TaggedFields::default(),
    };
    api_keys.push(api);
    let fetch = ApiVersionV4 {
        api_key: 1,
        min_version: 0,
        max_version: 16,
        tagged_fields: TaggedFields::default(),
    };
    api_keys.push(fetch);
    let describe_topic_partitions = ApiVersionV4 {
        api_key: 75,
        min_version: 0,
        max_version: 0,
        tagged_fields: TaggedFields::default(),
    };
    api_keys.push(describe_topic_partitions);

    let tagged_fields = TaggedFields::default();

    let response_header = ResponseHeaderV0 {
        correlation_id: request_header.correlation_id,
    };
    let response_body = ApiVersionsResponseV4 {
        error_code,
        api_keys,
        throttle_time_ms: 0,
        tagged_fields,
    };

    let mut buf_mut = BytesMut::new();
    response_header.write(&mut buf_mut);
    response_body.write(&mut buf_mut);
    buf_mut.freeze()
}

#[cfg(test)]
mod tests {
    // Import the message structs defined in the parent module (this file).
    use super::{ApiVersionV4, ApiVersionsRequestV4, ApiVersionsResponseV4};
    // Import the shared test helper function.
    use crate::protocol::tests::helpers::round_trip;
    // Import other necessary types for creating test instances.
    use crate::protocol::types::{CompactArray, CompactString, TaggedFields};
    use bytes::Bytes;
    use std::collections::BTreeMap;

    /// Tests the common case where requests and responses have no tagged fields.
    #[test]
    fn test_round_trip_api_versions_v4_common() {
        // Test a typical request.
        let request = ApiVersionsRequestV4 {
            client_software_name: CompactString("my-rust-client".to_string()),
            client_software_version: CompactString("0.1.0".to_string()),
            tagged_fields: TaggedFields::default(),
        };
        round_trip(request);

        // Test a typical response.
        let response = ApiVersionsResponseV4 {
            error_code: 0,
            api_keys: CompactArray(vec![
                ApiVersionV4 {
                    api_key: 0,
                    min_version: 1,
                    max_version: 8,
                    tagged_fields: TaggedFields::default(),
                },
                ApiVersionV4 {
                    api_key: 18,
                    min_version: 0,
                    max_version: 4,
                    tagged_fields: TaggedFields::default(),
                },
                ApiVersionV4 {
                    api_key: 75,
                    min_version: 0,
                    max_version: 0,
                    tagged_fields: TaggedFields::default(),
                },
            ]),
            throttle_time_ms: 150,
            tagged_fields: TaggedFields::default(),
        };
        round_trip(response);
    }

    /// Tests that unknown tagged fields are preserved on a round-trip, which
    /// is critical for forward compatibility (e.g., in a proxy).
    #[test]
    fn test_round_trip_api_versions_v4_with_tagged_fields() {
        // A response that contains a hypothetical future tagged field (tag ID 0).
        let mut tags = BTreeMap::new();
        tags.insert(0, Bytes::from_static(b"some-future-value"));

        let response_with_tags = ApiVersionsResponseV4 {
            error_code: 0,
            api_keys: CompactArray(vec![ApiVersionV4 {
                api_key: 18,
                min_version: 0,
                max_version: 4,
                // The inner struct can also have tagged fields.
                tagged_fields: TaggedFields::default(),
            }]),
            throttle_time_ms: 0,
            tagged_fields: TaggedFields(tags),
        };

        // This ensures that our serialization code correctly writes the unknown
        // tag and that our deserialization code correctly reads it back.
        round_trip(response_with_tags);
    }
}
