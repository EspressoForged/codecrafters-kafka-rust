// src/metadata/record.rs

use crate::metadata::{
    error::PrimitiveError,
    primitives::{CompactArray, FromKafkaBytes, UnsignedVarint},
};
use bytes::{Buf, Bytes};
use kafka_protocol::{messages::TopicName, protocol::StrBytes};
use uuid::Uuid;

#[derive(Debug)]
pub enum RecordType {
    Topic(TopicRecord),
    Partition(PartitionRecord),
    RawBytes(RawBytesRecord),
}

impl RecordType {
    pub fn new(bytes: &mut Bytes, length: i32) -> Result<Self, PrimitiveError> {
        let record_type = bytes.as_ref()[1] as i8;
        let record = match record_type {
            2 => RecordType::Topic(TopicRecord::from_kafka_bytes(bytes)?),
            3 => RecordType::Partition(PartitionRecord::from_kafka_bytes(bytes)?),
            _ => RecordType::RawBytes(RawBytesRecord::new(bytes, length)),
        };
        Ok(record)
    }
}

impl RecordType {
    pub fn try_get_topic(&self) -> Option<&TopicRecord> {
        if let Self::Topic(topic) = self {
            Some(topic)
        } else {
            None
        }
    }

    pub fn try_get_topic_partition(&self, topic_uuid: &Uuid) -> Option<&PartitionRecord> {
        if let Self::Partition(partition) = self {
            if partition.topic_uuid == *topic_uuid {
                return Some(partition);
            }
        }
        None
    }
}

#[derive(Debug)]
pub struct RawBytesRecord {
    pub data: Bytes,
}
impl RawBytesRecord {
    fn new(bytes: &mut Bytes, length: i32) -> Self {
        let data = bytes.copy_to_bytes(length as usize);
        Self { data }
    }
}

#[derive(Debug)]
pub struct TopicRecord {
    _frame_version: i8,
    _record_type: i8,
    _version: i8,
    pub topic_name: TopicName,
    pub uuid: Uuid,
    _tagged_fields_count: u8,
}

impl FromKafkaBytes for TopicRecord {
    fn from_kafka_bytes(bytes: &mut Bytes) -> Result<Self, PrimitiveError> {
        let _frame_version = bytes.get_i8();
        let _record_type = bytes.get_i8();
        let _version = bytes.get_i8();
        let name_length = UnsignedVarint::from_kafka_bytes(bytes)?;
        let buf = bytes.copy_to_bytes((name_length.0 - 1) as usize);
        let topic_name = TopicName(StrBytes::from_utf8(buf)?);
        let uuid = Uuid::from_kafka_bytes(bytes)?;
        let _tagged_fields_count = bytes.get_u8();

        Ok(Self {
            _frame_version,
            _record_type,
            _version,
            topic_name,
            uuid,
            _tagged_fields_count,
        })
    }
}

#[derive(Debug)]
pub struct PartitionRecord {
    _frame_version: i8,
    _record_type: i8,
    _version: i8,
    pub partition_id: i32,
    pub topic_uuid: Uuid,
    pub replica_array: CompactArray<i32>,
    pub in_sync_replica_array: CompactArray<i32>,
    pub removing_replica_array: CompactArray<i32>,
    pub adding_replica_array: CompactArray<i32>,
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub partition_epoch: i32,
    pub directories_array: CompactArray<Uuid>,
    pub tagged_fields_count: UnsignedVarint,
}

impl FromKafkaBytes for PartitionRecord {
    fn from_kafka_bytes(bytes: &mut Bytes) -> Result<Self, PrimitiveError> {
        Ok(Self {
            _frame_version: bytes.get_i8(),
            _record_type: bytes.get_i8(),
            _version: bytes.get_i8(),
            partition_id: bytes.get_i32(),
            topic_uuid: Uuid::from_kafka_bytes(bytes)?,
            replica_array: CompactArray::<i32>::from_kafka_bytes(bytes)?,
            in_sync_replica_array: CompactArray::<i32>::from_kafka_bytes(bytes)?,
            removing_replica_array: CompactArray::<i32>::from_kafka_bytes(bytes)?,
            adding_replica_array: CompactArray::<i32>::from_kafka_bytes(bytes)?,
            leader_id: bytes.get_i32(),
            leader_epoch: bytes.get_i32(),
            partition_epoch: bytes.get_i32(),
            directories_array: CompactArray::<Uuid>::from_kafka_bytes(bytes)?,
            tagged_fields_count: UnsignedVarint::from_kafka_bytes(bytes)?,
        })
    }
}
