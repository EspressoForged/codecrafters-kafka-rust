// src/protocol/messages.rs

use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};
use std::io::{Cursor, Read, Write};

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct NullableString {
    pub length: i16,
    pub characters: Vec<u8>,
}

impl Default for NullableString {
    fn default() -> Self {
        Self::new()
    }
}

impl NullableString {
    pub fn new() -> Self {
        Self {
            length: 0,
            characters: Vec::new(),
        }
    }

    pub fn len(&self) -> usize {
        2 + self.characters.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CompactString {
    pub length: i16,
    pub characters: Vec<u8>,
    pub tag: u8,
}

impl Default for CompactString {
    fn default() -> Self {
        Self::new()
    }
}

impl CompactString {
    pub fn new() -> Self {
        Self {
            length: 1,
            characters: Vec::new(),
            tag: 0x00,
        }
    }

    pub fn len(&self) -> usize {
        2 + self.characters.len() + 1
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct RequestHeaderV2 {
    pub message_size: i32,
    pub request_api_key: i16,
    pub request_api_version: i16,
    pub correlation_id: i32,
    pub client_id: NullableString,
}

impl From<&mut Cursor<&[u8]>> for RequestHeaderV2 {
    fn from(rdr: &mut Cursor<&[u8]>) -> Self {
        let message_size = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
        let request_api_key = ReadBytesExt::read_i16::<BigEndian>(rdr).unwrap();
        let request_api_version = ReadBytesExt::read_i16::<BigEndian>(rdr).unwrap();
        let correlation_id = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();

        let mut client_id = NullableString::new();
        client_id.length = ReadBytesExt::read_i16::<BigEndian>(rdr).unwrap();
        for _ in 0..client_id.length {
            client_id
                .characters
                .push(ReadBytesExt::read_u8(rdr).unwrap());
        }

        RequestHeaderV2 {
            message_size,
            request_api_key,
            request_api_version,
            correlation_id,
            client_id,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct ApiVersionsRequestV4 {
    pub message_size: i32,
    pub request_api_key: i16,
    pub request_api_version: i16,
    pub correlation_id: i32,
    pub client_id: CompactString,
    pub client_software_version: CompactString,
}

#[derive(Clone, Debug, Serialize)]
pub struct ResponseHeaderV1 {
    pub message_size: i32,
    pub correlation_id: i32,
}

impl ResponseHeaderV1 {
    pub fn new(correlation_id: i32) -> Self {
        Self {
            message_size: 0,
            correlation_id,
        }
    }
}

impl From<ResponseHeaderV1> for Vec<u8> {
    fn from(val: ResponseHeaderV1) -> Self {
        let mut output = Vec::new();
        WriteBytesExt::write_i32::<BigEndian>(&mut output, val.message_size).unwrap();
        WriteBytesExt::write_i32::<BigEndian>(&mut output, val.correlation_id).unwrap();
        output
    }
}

#[derive(Clone, Debug)]
pub struct ApiVersionsResponseV4 {
    pub header: ResponseHeaderV1,
    pub error_code: i16,
    pub api_keys: Vec<(i16, i16, i16)>,
    pub throttle_time_ms: i32,
}

impl ApiVersionsResponseV4 {
    pub fn new(correlation_id: i32) -> ApiVersionsResponseV4 {
        ApiVersionsResponseV4 {
            header: ResponseHeaderV1::new(correlation_id),
            error_code: 0,
            api_keys: Vec::new(),
            throttle_time_ms: 0,
        }
    }
}

impl From<ApiVersionsResponseV4> for Vec<u8> {
    fn from(val: ApiVersionsResponseV4) -> Self {
        let mut output = Vec::from(val.header);
        WriteBytesExt::write_i16::<BigEndian>(&mut output, val.error_code).unwrap();
        WriteBytesExt::write_i8(&mut output, (val.api_keys.len() + 1) as i8).unwrap(); // num api_keys + 1
        for api_key in val.api_keys {
            WriteBytesExt::write_i16::<BigEndian>(&mut output, api_key.0).unwrap();
            WriteBytesExt::write_i16::<BigEndian>(&mut output, api_key.1).unwrap();
            WriteBytesExt::write_i16::<BigEndian>(&mut output, api_key.2).unwrap();
            WriteBytesExt::write_i8(&mut output, 0).unwrap(); // TAG_BUFFER length
        }
        WriteBytesExt::write_i32::<BigEndian>(&mut output, val.throttle_time_ms).unwrap();
        WriteBytesExt::write_i8(&mut output, 0).unwrap(); // TAG_BUFFER length
        output
    }
}

#[derive(Clone, Debug)]
pub struct DescribeTopicPartitionsRequestV0Body {
    pub topics: Vec<String>,
    pub response_partition_limit: i32,
    pub cursor: Option<NextCursorStruct>,
}

impl Default for DescribeTopicPartitionsRequestV0Body {
    fn default() -> Self {
        Self::new()
    }
}

impl DescribeTopicPartitionsRequestV0Body {
    pub fn new() -> Self {
        Self {
            topics: Vec::new(),
            response_partition_limit: 0,
            cursor: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct DescribeTopicPartitionsRequestV0 {
    pub header: RequestHeaderV2,
    pub body: DescribeTopicPartitionsRequestV0Body,
}

impl From<&RequestHeaderV2> for DescribeTopicPartitionsRequestV0 {
    fn from(header: &RequestHeaderV2) -> Self {
        Self {
            header: header.clone(),
            body: DescribeTopicPartitionsRequestV0Body::new(),
        }
    }
}

impl From<&mut Cursor<&[u8]>> for DescribeTopicPartitionsRequestV0Body {
    fn from(rdr: &mut Cursor<&[u8]>) -> Self {
        let _ = ReadBytesExt::read_i8(rdr).unwrap(); // TAG_BUFFER
        let num_topics = ReadBytesExt::read_i8(rdr).unwrap(); // topics array length + 1
        let mut topics = Vec::new();
        for _ in 0..num_topics - 1 {
            let topic_name_len = ReadBytesExt::read_i8(rdr).unwrap();
            let mut topic_name = Vec::new();
            for _ in 0..topic_name_len - 1 {
                topic_name.push(ReadBytesExt::read_u8(rdr).unwrap());
            }
            topics.push(String::from_utf8(topic_name).unwrap());
            let _ = ReadBytesExt::read_i8(rdr).unwrap(); // TAG_BUFFER
        }
        let response_partition_limit = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
        let cursor_len = ReadBytesExt::read_i8(rdr).unwrap();
        println!("cursor len: {}", cursor_len);
        let cursor = if cursor_len <= 0 {
            None
        } else {
            // None
            unimplemented!()
        };
        DescribeTopicPartitionsRequestV0Body {
            topics,
            response_partition_limit,
            cursor,
        }
    }
}

#[derive(Clone, Debug)]
pub struct PartitionStruct {
    pub error_code: i16,
    pub partition_index: i32,
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub replica_nodes: i32,
    pub isr_nodes: i32,
    pub eligible_leader_replicas: i32,
    pub last_know_elr: i32,
    pub offline_replicas: i32,
}

#[derive(Clone, Debug)]
pub struct TopicStruct {
    pub error_code: i16,
    pub name: String,
    pub topic_id: Vec<i8>,
    pub is_internal: i8,
    pub partitions: Vec<PartitionStruct>,
    pub topic_authorized_operations: i32,
}

impl From<TopicStruct> for Vec<u8> {
    fn from(val: TopicStruct) -> Self {
        let mut output = Vec::new();
        WriteBytesExt::write_i16::<BigEndian>(&mut output, val.error_code).unwrap();
        WriteBytesExt::write_i8(&mut output, 1 + val.name.len() as i8).unwrap();
        for b in val.name.bytes() {
            WriteBytesExt::write_i8(&mut output, b as i8).unwrap();
        }
        for b in val.topic_id {
            WriteBytesExt::write_i8(&mut output, b).unwrap();
        }
        WriteBytesExt::write_i8(&mut output, val.is_internal).unwrap();
        WriteBytesExt::write_i8(&mut output, 1 + val.partitions.len() as i8).unwrap();
        WriteBytesExt::write_i32::<BigEndian>(&mut output, val.topic_authorized_operations)
            .unwrap();
        output
    }
}

#[derive(Clone, Debug)]
pub struct NextCursorStruct {
    pub topic_name: String,
    pub partition_index: i32,
}

#[derive(Clone, Debug)]
pub struct DescribeTopicPartitionsResponseV0 {
    pub header: ResponseHeaderV1,
    pub throttle_time_ms: i32,
    pub topics: Vec<TopicStruct>,
    pub next_cursor: Vec<NextCursorStruct>,
}

impl DescribeTopicPartitionsResponseV0 {
    pub fn new(correlation_id: i32) -> Self {
        Self {
            header: ResponseHeaderV1::new(correlation_id),
            throttle_time_ms: 0,
            topics: Vec::new(),
            next_cursor: Vec::new(),
        }
    }
}

impl From<DescribeTopicPartitionsResponseV0> for Vec<u8> {
    fn from(val: DescribeTopicPartitionsResponseV0) -> Self {
        let mut output = Vec::from(val.header);
        WriteBytesExt::write_i8(&mut output, 0).unwrap(); // TAG_BUFFER
        WriteBytesExt::write_i32::<BigEndian>(&mut output, val.throttle_time_ms).unwrap();
        WriteBytesExt::write_i8(&mut output, (val.topics.len() as i8) + 1).unwrap();
        for topic in val.topics {
            output.append(&mut Vec::<u8>::from(topic));
        }
        WriteBytesExt::write_i8(&mut output, 0).unwrap(); // TAG_BUFFER

        // HACK
        WriteBytesExt::write_i8(&mut output, -1).unwrap();
        WriteBytesExt::write_i8(&mut output, 0).unwrap();
        output
    }
}

#[cfg(test)]
mod tests {
    use traits::{BigEndianDeserializable, BigEndianSerializable};

    use crate::protocol::traits;

    use hex_literal::hex;

    use super::*;

    #[test]
    fn test_nullable_string() {
        let ns = NullableString {
            length: 13,
            characters: b"Hello, world!".iter().map(|c| *c).collect(),
        };
        println!("{:?}", ns);
        assert_eq!(ns.len(), 15);

        let ns_serialized_be = ns.to_vec_big_endian().unwrap();
        // let ns_serialized_be = traits::to_big_endian(&ns).unwrap();
        println!("{:?}", ns_serialized_be);

        let nns = NullableString::from_vec_big_endian(&ns_serialized_be).unwrap();
        println!("{:?}", nns);

        let ns1 = NullableString {
            length: -1,
            characters: Vec::new(),
        };
        println!("{:?}", ns1);
        assert_eq!(ns1.len(), 2);
        let ns1_serialized_be = ns1.to_vec_big_endian().unwrap();
        // let ns_serialized_be = traits::to_big_endian(&ns).unwrap();
        println!("{:?}", ns1_serialized_be);

        let nns1 = NullableString::from_vec_big_endian(&ns1_serialized_be).unwrap();
        println!("{:?}", nns1);
    }

    #[test]
    fn test_apiversions_request() {
        let request_bytes0 = hex!("00 00 00 23 00 12 00 04 00 00 00 07 00 09 6b 61 66 6b 61 2d 63 6c 69 00 0a 6b 61 66 6b 61 2d 63 6c 69 04 30 2e 31 00 ");
        // let response_bytes0 = hex!("00 00 00 1a 00 00 00 07 00 00 03 00 12 00 00 00 04 00 00 4b 00 00 00 00 00 00 00 00 00 00");
        let rbv0 = request_bytes0.to_vec();
        let header = RequestHeaderV2::from(&mut Cursor::new(&rbv0[..]));
        println!("{:2x?}", header);

        // let rb0_vec = Vec::from(request_bytes0);
        match ApiVersionsRequestV4::from_vec_big_endian(&request_bytes0.to_vec()) {
            Ok(avr40) => {
                println!("{:?}", avr40);
            }
            Err(e) => {
                println!("{:?}", e);
            }
        }
    }
}
