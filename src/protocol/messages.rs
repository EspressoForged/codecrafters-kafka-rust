use std::io::{Cursor, Read, Write};
use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};

#[derive(Clone, Debug)]
pub struct RequestHeaderV2 {
    pub message_size: i32,
    pub request_api_key: i16,
    pub request_api_version: i16,
    pub correlation_id: i32,
    pub client_id: Option<String>,
}

impl From<&mut Cursor<&[u8]>> for RequestHeaderV2 {
    fn from(rdr: &mut Cursor<&[u8]>) -> Self {
        let message_size = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
        let request_api_key = ReadBytesExt::read_i16::<BigEndian>(rdr).unwrap();
        let request_api_version = ReadBytesExt::read_i16::<BigEndian>(rdr).unwrap();
        let correlation_id = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
        let client_id_len = ReadBytesExt::read_i16::<BigEndian>(rdr).unwrap();
        let client_id = if client_id_len >= 0 {
            let mut client_id_buffer = Vec::new();
                for _ in 0..client_id_len {
                    client_id_buffer.push(ReadBytesExt::read_u8(rdr).unwrap());
                }
            Some(String::from_utf8(client_id_buffer).unwrap())
        } else {
            None
        };

        RequestHeaderV2 {
            message_size,
            request_api_key,
            request_api_version,
            correlation_id,
            client_id,
        }
    }
}

#[derive(Clone, Debug)]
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
        WriteBytesExt::write_i8(&mut output, (val.api_keys.len() + 1) as i8).unwrap();   // num api_keys + 1
        for api_key in val.api_keys {
            WriteBytesExt::write_i16::<BigEndian>(&mut output, api_key.0).unwrap();
            WriteBytesExt::write_i16::<BigEndian>(&mut output, api_key.1).unwrap();
            WriteBytesExt::write_i16::<BigEndian>(&mut output, api_key.2).unwrap();
            WriteBytesExt::write_i8(&mut output, 0).unwrap();    // TAG_BUFFER length
        }
        WriteBytesExt::write_i32::<BigEndian>(&mut output, val.throttle_time_ms).unwrap();
        WriteBytesExt::write_i8(&mut output, 0).unwrap();    // TAG_BUFFER length
        output
    }
}

#[derive(Clone, Debug)]
pub struct DescribeTopicPartitionsRequestV0Body {
    pub topics: Vec<String>,
    pub response_partition_limit: i32,
    pub cursor: Option<NextCursorStruct>,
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
        let _ = ReadBytesExt::read_i8(rdr).unwrap();    // TAG_BUFFER
        let num_topics = ReadBytesExt::read_i8(rdr).unwrap();    // topics array length + 1
        let mut topics = Vec::new();
        for _ in 0..num_topics - 1 {
            let topic_name_len = ReadBytesExt::read_i8(rdr).unwrap();
            let mut topic_name = Vec::new();
            for _ in 0..topic_name_len - 1 {
                topic_name.push(ReadBytesExt::read_u8(rdr).unwrap());
            }
            topics.push(String::from_utf8(topic_name).unwrap());
            let _ = ReadBytesExt::read_i8(rdr).unwrap();    // TAG_BUFFER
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
        WriteBytesExt::write_i32::<BigEndian>(&mut output, val.topic_authorized_operations).unwrap();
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
        WriteBytesExt::write_i8(&mut output, 0).unwrap();    // TAG_BUFFER
        WriteBytesExt::write_i32::<BigEndian>(&mut output, val.throttle_time_ms).unwrap();
        WriteBytesExt::write_i8(&mut output, (val.topics.len() as i8) + 1).unwrap();
        for topic in val.topics {
            output.append(&mut Vec::<u8>::from(topic));
        }
        WriteBytesExt::write_i8(&mut output, 0).unwrap();    // TAG_BUFFER

        // HACK
        WriteBytesExt::write_i8(&mut output, -1).unwrap();
        WriteBytesExt::write_i8(&mut output, 0).unwrap();
        output
    }
}
