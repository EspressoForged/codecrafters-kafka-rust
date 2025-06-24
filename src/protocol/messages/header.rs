// src/protocol/messages/header.rs

use crate::protocol::{KafkaError, TaggedFields};
use crate::protocol::traits::{KafkaDeserializable, KafkaSerializable};
use crate::protocol::types::NullableString;
use bytes::{BufMut, Bytes};

/// Represents the header for a Kafka request or response, version 2.
///
/// This version is not "flexible" and uses a NULLABLE_STRING for the client ID.
#[derive(Debug, PartialEq)]
pub struct RequestHeaderV2 {
    /// The API key of the request.
    pub request_api_key: i16,
    /// The API version of the request.
    pub request_api_version: i16,
    /// A user-supplied integer for matching requests and responses.
    pub correlation_id: i32,
    /// The client ID, which can be null.
    pub client_id: NullableString,
    ///// Tagged fields
    pub tagged_fields: TaggedFields,
}

impl KafkaSerializable for RequestHeaderV2 {
    fn write(&self, buf: &mut impl BufMut) {
        self.request_api_key.write(buf);
        self.request_api_version.write(buf);
        self.correlation_id.write(buf);
        self.client_id.write(buf);
        self.tagged_fields.write(buf);
    }
}

impl KafkaDeserializable for RequestHeaderV2 {
    fn read(buf: &mut Bytes) -> Result<Self, crate::protocol::KafkaError> {
        let request_api_key = i16::read(buf)?;
        let request_api_version = i16::read(buf)?;
        let correlation_id = i32::read(buf)?;
        let client_id = NullableString::read(buf)?;
        let tagged_fields = TaggedFields::read(buf)?;

        Ok(Self {
            request_api_key,
            request_api_version,
            correlation_id,
            client_id,
            tagged_fields,
        })
    }
}

//======================================================================//
//  ResponseHeader V0
//======================================================================//

/// Represents a Kafka response header, version 0.
/// This is a non-flexible "legacy" header.
#[derive(Debug, PartialEq, Default, Clone, Copy)]
pub struct ResponseHeaderV0 {
    /// The correlation ID from the request, used to match responses to requests.
    pub correlation_id: i32,
}

impl KafkaSerializable for ResponseHeaderV0 {
    fn write(&self, buf: &mut impl BufMut) {
        self.correlation_id.write(buf);
    }
}

impl KafkaDeserializable for ResponseHeaderV0 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            correlation_id: i32::read(buf)?,
        })
    }
}

//======================================================================//
//  ResponseHeader V1
//======================================================================//

/// Represents a Kafka response header, version 1.
/// This is the first "flexible" response header version.
#[derive(Debug, PartialEq, Default, Clone)]
pub struct ResponseHeaderV1 {
    /// The correlation ID from the request.
    pub correlation_id: i32,
    /// The tagged fields. This is new in V1.
    pub tagged_fields: TaggedFields,
}

impl KafkaSerializable for ResponseHeaderV1 {
    fn write(&self, buf: &mut impl BufMut) {
        self.correlation_id.write(buf);
        self.tagged_fields.write(buf);
    }
}

impl KafkaDeserializable for ResponseHeaderV1 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            correlation_id: i32::read(buf)?,
            tagged_fields: TaggedFields::read(buf)?,
        })
    }
}

#[cfg(test)]
mod tests {
    // Import the message struct defined in the parent module (this file).
    use super::RequestHeaderV2;
    use super::ResponseHeaderV0;

    // Import the shared test helper function.
    use crate::protocol::tests::helpers::round_trip;
    // Import other necessary types for creating test instances.
    use crate::protocol::types::NullableString;
    use crate::protocol::TaggedFields;
    use super::ResponseHeaderV1;
    use bytes::Bytes;
    use std::collections::BTreeMap;

    #[test]
    fn test_round_trip_request_header_v2() {
        // Test with a present client_id.
        let header_present = RequestHeaderV2 {
            request_api_key: 18, // ApiVersions key
            request_api_version: 2,
            correlation_id: 12345,
            client_id: NullableString(Some("my-test-client".to_string())),
            tagged_fields: TaggedFields::default(),
        };
        round_trip(header_present);

        // Test with a null client_id.
        let header_null = RequestHeaderV2 {
            request_api_key: 3, // Metadata key
            request_api_version: 9,
            correlation_id: 9876,
            client_id: NullableString(None),
            tagged_fields: TaggedFields::default(),
        };
        round_trip(header_null);
    }

    #[test]
    fn test_round_trip_response_header_v0() {
        let header = ResponseHeaderV0 {
            correlation_id: 12345,
        };
        round_trip(header);
    }

    #[test]
    fn test_round_trip_response_header_v1() {
        // Test with the common case of no tagged fields.
        let header_empty_tags = ResponseHeaderV1 {
            correlation_id: 54321,
            tagged_fields: TaggedFields::default(),
        };
        round_trip(header_empty_tags);

        // Test with a populated tagged field to ensure forward compatibility.
        let mut tags = BTreeMap::new();
        tags.insert(0, Bytes::from_static(b"some-future-data"));
        let header_with_tags = ResponseHeaderV1 {
            correlation_id: 9876,
            tagged_fields: TaggedFields(tags),
        };
        round_trip(header_with_tags);
    }    
}    
