// src/metadata/record.rs

use crate::{
    metadata::primitives::{_CompactArray, _KafkaDeserializable, _UnsignedVarint},
    protocol::KafkaError,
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
    pub fn new(bytes: &mut Bytes, length: i32) -> Result<Self, KafkaError> {
        let record_type = bytes.as_ref()[1] as i8;
        let record = match record_type {
            2 => RecordType::Topic(TopicRecord::read(bytes)?),
            3 => RecordType::Partition(PartitionRecord::read(bytes)?),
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

impl _KafkaDeserializable for TopicRecord {
    fn read(bytes: &mut Bytes) -> Result<Self, KafkaError> {
        let _frame_version = bytes.get_i8();
        let _record_type = bytes.get_i8();
        let _version = bytes.get_i8();
        let name_length = _UnsignedVarint::read(bytes)?;
        let buf = bytes.copy_to_bytes((name_length.0 - 1) as usize);
        let topic_name = TopicName(StrBytes::from_utf8(buf)?);
        let uuid = Uuid::read(bytes)?;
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
    pub replica_array: _CompactArray<i32>,
    pub in_sync_replica_array: _CompactArray<i32>,
    pub removing_replica_array: _CompactArray<i32>,
    pub adding_replica_array: _CompactArray<i32>,
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub partition_epoch: i32,
    pub directories_array: _CompactArray<Uuid>,
    pub tagged_fields_count: _UnsignedVarint,
}

impl _KafkaDeserializable for PartitionRecord {
    fn read(bytes: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            _frame_version: bytes.get_i8(),
            _record_type: bytes.get_i8(),
            _version: bytes.get_i8(),
            partition_id: bytes.get_i32(),
            topic_uuid: Uuid::read(bytes)?,
            replica_array: _CompactArray::<i32>::read(bytes)?,
            in_sync_replica_array: _CompactArray::<i32>::read(bytes)?,
            removing_replica_array: _CompactArray::<i32>::read(bytes)?,
            adding_replica_array: _CompactArray::<i32>::read(bytes)?,
            leader_id: bytes.get_i32(),
            leader_epoch: bytes.get_i32(),
            partition_epoch: bytes.get_i32(),
            directories_array: _CompactArray::<Uuid>::read(bytes)?,
            tagged_fields_count: _UnsignedVarint::read(bytes)?,
        })
    }
}
