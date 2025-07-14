// src/metadata/record.rs

use crate::{
    metadata::primitives::{_CompactArray, _CompactString, _KafkaDeserializable, _UnsignedVarint, _Varint},
    // protocol::{types::UnsignedVarint, CompactArray, KafkaDeserializable, KafkaError, KafkaSerializable},
    protocol::KafkaError,
};
use bytes::{Buf, BufMut, Bytes};
use kafka_protocol::{messages::TopicName, protocol::StrBytes};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug)]
pub enum RecordType {
    Topic(TopicRecord),
    Partition(PartitionRecord),
    // FeatureLevel(FeatureLevelRecord),
    RawBytes(RawBytesRecord),
}

impl RecordType {
    pub fn new(bytes: &mut Bytes, length: i32) -> Result<Self, KafkaError> {
        let record_type = bytes.as_ref()[1] as i8;
        let record = match record_type {
            2 => RecordType::Topic(TopicRecord::read(bytes)?),
            3 => RecordType::Partition(PartitionRecord::read(bytes)?),
            // 12 => RecordType::FeatureLevel(FeatureLevelRecord::read(bytes)?),
            _ => RecordType::RawBytes(RawBytesRecord::new(bytes, length)),
        };
        Ok(record)
    }
}

// impl KafkaSerializable for RecordType {
//     fn write(&self, bytes: &mut impl BufMut) {
//         match self {
//             // RecordType::Topic(topic) => topic.serialize(bytes),
//             // RecordType::Partition(partition) => partition.serialize(bytes),
//             RecordType::FeatureLevel(feature_level) => feature_level.write(bytes),
//             RecordType::RawBytes(raw_bytes) => raw_bytes.write(bytes),
//             _ => (),
//         }
//     }
// }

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
// impl KafkaSerializable for RawBytesRecord {
//     fn write(&self, bytes: &mut impl BufMut) {
//         bytes.put_slice(&self.data);
//     }
// }

#[derive(Debug)]
pub struct TopicRecord {
    _frame_version: i8,
    _record_type: i8,
    _version: i8,
    // pub topic_name: _CompactString,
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
        // let topic_name = _CompactString(String::from_utf8(buf.to_vec())?);  // Refactor to kafka_protocol::TopicName for seamless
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

// #[derive(Debug)]
// pub struct FeatureLevelRecord {
//     frame_version: i8,
//     record_type: i8,
//     version: i8,
//     name_length: _UnsignedVarint,
//     name: String,
//     feature_level: i16,
//     tagged_fields_count: _UnsignedVarint,
// }

// impl _KafkaDeserializable for FeatureLevelRecord {
//     fn read(bytes: &mut Bytes) -> Result<Self, KafkaError> {
//         let frame_version: i8 = bytes.get_i8();
//         let record_type: i8 = bytes.get_i8();
//         let version: i8 = bytes.get_i8();
//         let name_length = _UnsignedVarint::read(bytes)?;
//         let name: String =
//             String::from_utf8_lossy(&bytes.copy_to_bytes(name_length.0 as usize - 1)).to_string();
//         let feature_level: i16 = bytes.get_i16();
//         let tagged_fields_count = _UnsignedVarint::read(bytes)?;

//         Ok(Self {
//             frame_version,
//             record_type,
//             version,
//             name_length,
//             name,
//             feature_level,
//             tagged_fields_count,
//         })
//     }
// }

// impl KafkaSerializable for FeatureLevelRecord {
//     fn write(&self, bytes: &mut impl BufMut) {
//         bytes.put_i8(self.frame_version);
//         bytes.put_i8(self.record_type);
//         bytes.put_i8(self.version);
//         self.name_length.write(bytes);
//         bytes.put_slice(self.name.as_bytes());
//         bytes.put_i16(self.feature_level);
//         self.tagged_fields_count.write(bytes);
//     }
// }
