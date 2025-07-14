// src/metadata/record.rs

//! Defines the specific types of records that can appear in a metadata log,
//! such as topic and partition information.

use super::primitives::{CompactArray, CompactString, Decodable, PrimitiveError, UnsignedVarint};
use bytes::{Buf, Bytes};
use uuid::Uuid;

/// An enum representing the different kinds of metadata records.
#[derive(Debug)]
pub enum RecordType {
    /// A record containing information about a topic.
    Topic(TopicRecord),
    /// A record containing information about a partition.
    Partition(PartitionRecord),
    /// A record containing raw, unparsed bytes for unknown or unsupported record types.
    RawBytes(RawBytesRecord),
}

impl RecordType {
    pub fn new(bytes: &mut Bytes, length: i32) -> Result<Self, PrimitiveError> {
        let record_type = bytes.as_ref()[1] as i8;
        let record = match record_type {
            2 => RecordType::Topic(TopicRecord::decode(bytes)?),
            3 => RecordType::Partition(PartitionRecord::decode(bytes)?),
            // 12 => RecordType::FeatureLevel(FeatureLevelRecord::read(bytes)?),
            _ => RecordType::RawBytes(RawBytesRecord::new(bytes, length)),
        };
        Ok(record)
    }

    /// If the record is a `Topic` variant, returns a reference to the `TopicRecord`.
    pub fn try_get_topic(&self) -> Option<&TopicRecord> {
        if let Self::Topic(topic) = self {
            Some(topic)
        } else {
            None
        }
    }

    /// If the record is a `Partition` variant and its topic UUID matches,
    /// returns a reference to the `PartitionRecord`.
    pub fn try_get_topic_partition(&self, topic_uuid: &Uuid) -> Option<&PartitionRecord> {
        if let Self::Partition(partition) = self {
            if partition.topic_uuid == *topic_uuid {
                return Some(partition);
            }
        }
        None
    }
}

/// A wrapper for unparsed record data.
#[derive(Debug)]
pub struct RawBytesRecord {
    pub data: Bytes,
}

// BUG: This is different than before. Not fixed length.
impl RawBytesRecord {
    fn new(bytes: &mut Bytes, length: i32) -> Self {
        let data = bytes.copy_to_bytes(length as usize);
        Self { data }
    }
}

/// A metadata record describing a topic. (Type ID: 2)
#[derive(Debug)]
pub struct TopicRecord {
    pub frame_version: i8,
    pub record_type: i8,
    pub version: i8,
    pub topic_name: CompactString,
    pub uuid: Uuid,
    pub tagged_fields_count: u8,
}

impl Decodable for TopicRecord {
    /// Decodes a `TopicRecord` from a buffer.
    ///
    /// The binary format includes a `COMPACT_STRING` for the topic name.
    ///
    /// # Errors
    ///
    /// - `PrimitiveError::InsufficientData`: If the buffer is incomplete.
    /// - `PrimitiveError::InvalidUtf8String`: If the topic name bytes are not
    ///   valid UTF-8. (Note: This error variant must be added to `primitives.rs`).
    fn decode(buf: &mut Bytes) -> Result<Self, PrimitiveError> {
        let frame_version = buf.get_i8();
        let record_type = buf.get_i8();
        let version = buf.get_i8();

        let topic_name = CompactString::decode(buf)?;
        let uuid = Uuid::decode(buf)?;
        let tagged_fields_count = buf.get_u8();

        Ok(Self {
            frame_version,
            record_type,
            version,
            topic_name,
            uuid,
            tagged_fields_count,
        })
    }
}

/// A metadata record describing a partition. (Type ID: 3)
#[derive(Debug)]
pub struct PartitionRecord {
    pub frame_version: i8,
    pub record_type: i8,
    pub version: i8,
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

impl Decodable for PartitionRecord {
    /// Decodes a `PartitionRecord` from a buffer.
    ///
    /// The binary format includes several `COMPACT_ARRAY` fields.
    ///
    /// # Errors
    ///
    /// - `PrimitiveError::InsufficientData`: If the buffer is incomplete.
    ///
    /// # Panics
    ///
    /// This code will not compile until `impl Decodable for i32` is added to `primitives.rs`,
    /// as `CompactArray<T>` requires `T` to be `Decodable`.
    fn decode(buf: &mut Bytes) -> Result<Self, PrimitiveError> {
        Ok(Self {
            frame_version: buf.get_i8(),
            record_type: buf.get_i8(),
            version: buf.get_i8(),
            partition_id: buf.get_i32(),
            topic_uuid: Uuid::decode(buf)?,
            replica_array: CompactArray::<i32>::decode(buf)?,
            in_sync_replica_array: CompactArray::<i32>::decode(buf)?,
            removing_replica_array: CompactArray::<i32>::decode(buf)?,
            adding_replica_array: CompactArray::<i32>::decode(buf)?,
            leader_id: buf.get_i32(),
            leader_epoch: buf.get_i32(),
            partition_epoch: buf.get_i32(),
            directories_array: CompactArray::<Uuid>::decode(buf)?,
            tagged_fields_count: UnsignedVarint::decode(buf)?,
        })
    }
}