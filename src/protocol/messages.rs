// src/protocol/messages.rs
use std::io::{self, Cursor, Read, Write};

use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};

use crate::protocol::error::ProtocolError;
use crate::protocol::traits::{Decodable, Encodable};

// --- VarInt Helper Functions ---
fn write_varint<W: Write>(mut value: i32, writer: &mut W) -> io::Result<usize> {
    let mut bytes_written = 0;
    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        writer.write_all(&[byte])?;
        bytes_written += 1;
        if value == 0 {
            break;
        }
    }
    Ok(bytes_written)
}

fn read_varint(reader: &mut Cursor<&[u8]>) -> io::Result<i32> {
    let mut value = 0;
    let mut shift = 0;
    loop {
        let byte = reader.read_u8()?;
        value |= ((byte & 0x7F) as i32) << shift;
        shift += 7;
        if (byte & 0x80) == 0 {
            break;
        }
    }
    Ok(value)
}

// --- NullableString ---
#[derive(Clone, Debug, Default)]
pub struct NullableString {
    pub characters: Option<String>,
}

impl Encodable for NullableString {
    fn encode<W: Write>(&self, buf: &mut W, _version: i16) -> Result<(), ProtocolError> {
        match &self.characters {
            Some(s) => {
                buf.write_i16::<BigEndian>(s.len() as i16)?;
                buf.write_all(s.as_bytes())?;
            }
            None => {
                buf.write_i16::<BigEndian>(-1)?;
            }
        }
        Ok(())
    }
}

impl Decodable for NullableString {
    fn decode(rdr: &mut Cursor<&[u8]>, _version: i16) -> Result<Self, ProtocolError> {
        let length = rdr.read_i16::<BigEndian>()?;
        if length == -1 {
            return Ok(NullableString { characters: None });
        }
        if length < 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "Invalid string length").into());
        }
        let mut buffer = vec![0; length as usize];
        rdr.read_exact(&mut buffer)?;
        Ok(NullableString {
            characters: Some(String::from_utf8(buffer)?),
        })
    }
}

// --- CompactString ---
#[derive(Clone, Debug, Default)]
pub struct CompactString {
    pub characters: Option<String>,
}

impl Encodable for CompactString {
    fn encode<W: Write>(&self, buf: &mut W, _version: i16) -> Result<(), ProtocolError> {
        match &self.characters {
            Some(s) => {
                write_varint((s.len() + 1) as i32, buf)?;
                buf.write_all(s.as_bytes())?;
            }
            None => {
                write_varint(0, buf)?;
            }
        }
        Ok(())
    }
}

impl Decodable for CompactString {
    fn decode(rdr: &mut Cursor<&[u8]>, _version: i16) -> Result<Self, ProtocolError> {
        let len_plus_one = read_varint(rdr)?;
        if len_plus_one == 0 {
            return Ok(CompactString { characters: None });
        }
        if len_plus_one < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid compact string length",
            )
            .into());
        }
        let len = (len_plus_one - 1) as usize;
        let mut buffer = vec![0; len];
        rdr.read_exact(&mut buffer)?;
        Ok(CompactString {
            characters: Some(String::from_utf8(buffer)?),
        })
    }
}

// --- Message Structs ---
#[derive(Clone, Debug)]
pub struct RequestHeaderV2 {
    pub message_size: i32,
    pub request_api_key: i16,
    pub request_api_version: i16,
    pub correlation_id: i32,
    pub client_id: NullableString,
}

impl Decodable for RequestHeaderV2 {
    fn decode(rdr: &mut Cursor<&[u8]>, version: i16) -> Result<Self, ProtocolError> {
        let message_size = rdr.read_i32::<BigEndian>()?;
        let request_api_key = rdr.read_i16::<BigEndian>()?;
        let request_api_version = rdr.read_i16::<BigEndian>()?;
        let correlation_id = rdr.read_i32::<BigEndian>()?;
        let client_id = NullableString::decode(rdr, version)?;

        Ok(RequestHeaderV2 {
            message_size,
            request_api_key,
            request_api_version,
            correlation_id,
            client_id,
        })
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

impl Encodable for ResponseHeaderV1 {
    fn encode<W: Write>(&self, buf: &mut W, _version: i16) -> Result<(), ProtocolError> {
        let total_size = 4 + self.message_size;
        buf.write_i32::<BigEndian>(total_size)?;
        buf.write_i32::<BigEndian>(self.correlation_id)?;
        Ok(())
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

impl Encodable for ApiVersionsResponseV4 {
    fn encode<W: Write>(&self, buf: &mut W, version: i16) -> Result<(), ProtocolError> {
        let mut body_buf = Vec::new();
        body_buf.write_i16::<BigEndian>(self.error_code)?;
        write_varint((self.api_keys.len() + 1) as i32, &mut body_buf)?;
        for (api_key, min_ver, max_ver) in &self.api_keys {
            body_buf.write_i16::<BigEndian>(*api_key)?;
            body_buf.write_i16::<BigEndian>(*min_ver)?;
            body_buf.write_i16::<BigEndian>(*max_ver)?;
            write_varint(0, &mut body_buf)?;
        }
        body_buf.write_i32::<BigEndian>(self.throttle_time_ms)?;
        write_varint(0, &mut body_buf)?;

        let mut header = self.header.clone();
        header.message_size = body_buf.len() as i32;

        header.encode(buf, version)?;
        buf.write_all(&body_buf)?;

        Ok(())
    }
}

// ---- DescribeTopicPartitions V0 Request ----
#[derive(Clone, Debug, Default)]
pub struct DescribeTopicPartitionsRequestV0Body {
    pub topics: Vec<CompactString>,
}

impl Decodable for DescribeTopicPartitionsRequestV0Body {
    fn decode(rdr: &mut Cursor<&[u8]>, version: i16) -> Result<Self, ProtocolError> {
        let num_topics_plus_one = read_varint(rdr)?;
        let num_topics = (num_topics_plus_one - 1) as usize;
        let mut topics = Vec::with_capacity(num_topics);
        for _ in 0..num_topics {
            topics.push(CompactString::decode(rdr, version)?);
        }
        Ok(DescribeTopicPartitionsRequestV0Body { topics })
    }
}

// ---- DescribeTopicPartitions V0 Response ----
#[derive(Clone, Debug)]
pub struct PartitionResponseV0 {
    pub error_code: i16,
    pub partition_index: i32,
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub replica_nodes: Vec<i32>,
    pub isr_nodes: Vec<i32>,
}

impl Encodable for PartitionResponseV0 {
    fn encode<W: Write>(&self, buf: &mut W, _version: i16) -> Result<(), ProtocolError> {
        buf.write_i16::<BigEndian>(self.error_code)?;
        buf.write_i32::<BigEndian>(self.partition_index)?;
        buf.write_i32::<BigEndian>(self.leader_id)?;
        buf.write_i32::<BigEndian>(self.leader_epoch)?;
        write_varint((self.replica_nodes.len() + 1) as i32, buf)?;
        for node_id in &self.replica_nodes {
            buf.write_i32::<BigEndian>(*node_id)?;
        }
        write_varint((self.isr_nodes.len() + 1) as i32, buf)?;
        for node_id in &self.isr_nodes {
            buf.write_i32::<BigEndian>(*node_id)?;
        }
        write_varint(0, buf)?;
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct TopicResponseV0 {
    pub error_code: i16,
    pub name: CompactString,
    pub is_internal: bool,
    pub partitions: Vec<PartitionResponseV0>,
}

impl Encodable for TopicResponseV0 {
    fn encode<W: Write>(&self, buf: &mut W, version: i16) -> Result<(), ProtocolError> {
        buf.write_i16::<BigEndian>(self.error_code)?;
        self.name.encode(buf, version)?;
        buf.write_u8(if self.is_internal { 1 } else { 0 })?;
        write_varint((self.partitions.len() + 1) as i32, buf)?;
        for partition in &self.partitions {
            partition.encode(buf, version)?;
        }
        write_varint(0, buf)?;
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct DescribeTopicPartitionsResponseV0 {
    pub header: ResponseHeaderV1,
    pub throttle_time_ms: i32,
    pub topics: Vec<TopicResponseV0>,
}

impl DescribeTopicPartitionsResponseV0 {
    pub fn new(correlation_id: i32) -> Self {
        Self {
            header: ResponseHeaderV1::new(correlation_id),
            throttle_time_ms: 0,
            topics: Vec::new(),
        }
    }
}

impl Encodable for DescribeTopicPartitionsResponseV0 {
    fn encode<W: Write>(&self, buf: &mut W, version: i16) -> Result<(), ProtocolError> {
        let mut body_buf = Vec::new();
        body_buf.write_i32::<BigEndian>(self.throttle_time_ms)?;
        write_varint((self.topics.len() + 1) as i32, &mut body_buf)?;
        for topic in &self.topics {
            topic.encode(&mut body_buf, version)?;
        }
        write_varint(0, &mut body_buf)?;

        let mut header = self.header.clone();
        header.message_size = body_buf.len() as i32;

        header.encode(buf, version)?;
        buf.write_all(&body_buf)?;
        Ok(())
    }
}

// ---- Fetch V16 Request ----
#[derive(Debug, Clone)]
pub struct FetchPartitionV16 {
    pub partition_index: i32,
    pub fetch_offset: i64,
    pub partition_max_bytes: i32,
}

impl Decodable for FetchPartitionV16 {
    fn decode(rdr: &mut Cursor<&[u8]>, _version: i16) -> Result<Self, ProtocolError> {
        let partition_index = rdr.read_i32::<BigEndian>()?;
        rdr.read_i32::<BigEndian>()?; // current_leader_epoch - unused
        let fetch_offset = rdr.read_i64::<BigEndian>()?;
        rdr.read_i64::<BigEndian>()?; // log_start_offset - unused
        let partition_max_bytes = rdr.read_i32::<BigEndian>()?;
        read_varint(rdr)?; // Skip tagged fields
        Ok(Self {
            partition_index,
            fetch_offset,
            partition_max_bytes,
        })
    }
}

#[derive(Debug, Clone)]
pub struct FetchTopicV16 {
    pub topic_id: [u8; 16],
    pub partitions: Vec<FetchPartitionV16>,
}

impl Decodable for FetchTopicV16 {
    fn decode(rdr: &mut Cursor<&[u8]>, version: i16) -> Result<Self, ProtocolError> {
        let mut topic_id = [0u8; 16];
        rdr.read_exact(&mut topic_id)?;

        let num_partitions_plus_one = read_varint(rdr)?;
        let num_partitions = (num_partitions_plus_one - 1) as usize;
        let mut partitions = Vec::with_capacity(num_partitions);
        for _ in 0..num_partitions {
            partitions.push(FetchPartitionV16::decode(rdr, version)?);
        }

        read_varint(rdr)?;
        Ok(Self {
            topic_id,
            partitions,
        })
    }
}

#[derive(Debug, Clone)]
pub struct FetchRequestV16 {
    pub max_wait_ms: i32,
    pub min_bytes: i32,
    pub max_bytes: i32,
    pub topics: Vec<FetchTopicV16>,
}

impl Decodable for FetchRequestV16 {
    fn decode(rdr: &mut Cursor<&[u8]>, version: i16) -> Result<Self, ProtocolError> {
        rdr.read_i32::<BigEndian>()?; // replica_id - unused
        let max_wait_ms = rdr.read_i32::<BigEndian>()?;
        let min_bytes = rdr.read_i32::<BigEndian>()?;
        let max_bytes = rdr.read_i32::<BigEndian>()?;
        rdr.read_u8()?; // isolation_level - unused
        rdr.read_i32::<BigEndian>()?; // session_id
        rdr.read_i32::<BigEndian>()?; // session_epoch

        let num_topics_plus_one = read_varint(rdr)?;
        let num_topics = (num_topics_plus_one - 1) as usize;
        let mut topics = Vec::with_capacity(num_topics);
        for _ in 0..num_topics {
            topics.push(FetchTopicV16::decode(rdr, version)?);
        }

        read_varint(rdr)?; // Forgotten topics - unused
        read_varint(rdr)?; // Rack ID - unused
        Ok(Self {
            max_wait_ms,
            min_bytes,
            max_bytes,
            topics,
        })
    }
}

// ---- Fetch V16 Response ----
#[derive(Debug, Clone)]
pub struct FetchablePartitionResponseV16 {
    pub partition_index: i32,
    pub error_code: i16,
    pub high_watermark: i64,
    pub record_set: Vec<u8>,
}

impl Encodable for FetchablePartitionResponseV16 {
    fn encode<W: Write>(&self, buf: &mut W, _version: i16) -> Result<(), ProtocolError> {
        buf.write_i16::<BigEndian>(self.error_code)?;
        buf.write_i64::<BigEndian>(self.high_watermark)?;

        if self.record_set.is_empty() {
            write_varint(0, buf)?;
        } else {
            write_varint((self.record_set.len() + 1) as i32, buf)?;
            buf.write_all(&self.record_set)?;
        }

        write_varint(0, buf)?;
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct FetchableTopicResponseV16 {
    pub topic_id: [u8; 16],
    pub partitions: Vec<FetchablePartitionResponseV16>,
}

impl Encodable for FetchableTopicResponseV16 {
    fn encode<W: Write>(&self, buf: &mut W, version: i16) -> Result<(), ProtocolError> {
        buf.write_all(&self.topic_id)?;

        write_varint((self.partitions.len() + 1) as i32, buf)?;
        for partition in &self.partitions {
            partition.encode(buf, version)?;
        }

        write_varint(0, buf)?;
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct FetchResponseV16 {
    pub header: ResponseHeaderV1,
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub session_id: i32,
    pub topics: Vec<FetchableTopicResponseV16>,
}

impl Encodable for FetchResponseV16 {
    fn encode<W: Write>(&self, buf: &mut W, version: i16) -> Result<(), ProtocolError> {
        let mut body_buf = Vec::new();
        body_buf.write_i32::<BigEndian>(self.throttle_time_ms)?;
        body_buf.write_i16::<BigEndian>(self.error_code)?;
        body_buf.write_i32::<BigEndian>(self.session_id)?;

        write_varint((self.topics.len() + 1) as i32, &mut body_buf)?;
        for topic in &self.topics {
            topic.encode(&mut body_buf, version)?;
        }

        write_varint(0, &mut body_buf)?;

        let mut header = self.header.clone();
        header.message_size = body_buf.len() as i32;

        header.encode(buf, version)?;
        buf.write_all(&body_buf)?;

        Ok(())
    }
}
