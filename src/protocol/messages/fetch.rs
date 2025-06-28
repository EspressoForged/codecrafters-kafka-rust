// src/protocol/messages/fetch.rs

use crate::metadata::metadata::{read_partition_metadata, MetadataFile};
use crate::metadata::read_cluster_metadata;
use crate::protocol::error::KafkaError;
use crate::protocol::messages::header::ResponseHeaderV1;
use crate::protocol::traits::{KafkaDeserializable, KafkaSerializable};
use crate::protocol::types::{CompactArray, NullableRecords, TaggedFields};
use crate::protocol::RequestHeaderV2;
use bytes::{BufMut, Bytes, BytesMut};
use uuid::Uuid;

//======================================================================//
// FetchRequest V16 Structures
//======================================================================//

#[derive(Debug, PartialEq, Default)]
pub struct FetchPartitionV16 {
    pub partition: i32,
    pub current_leader_epoch: i32,
    pub fetch_offset: i64,
    pub last_fetched_epoch: i32,
    pub log_start_offset: i64,
    pub partition_max_bytes: i32,
    pub tagged_fields: TaggedFields,
}

impl KafkaSerializable for FetchPartitionV16 {
    fn write(&self, buf: &mut impl BufMut) {
        self.partition.write(buf);
        self.current_leader_epoch.write(buf);
        self.fetch_offset.write(buf);
        self.last_fetched_epoch.write(buf);
        self.log_start_offset.write(buf);
        self.partition_max_bytes.write(buf);
        self.tagged_fields.write(buf);
    }
}

impl KafkaDeserializable for FetchPartitionV16 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            partition: i32::read(buf)?,
            current_leader_epoch: i32::read(buf)?,
            fetch_offset: i64::read(buf)?,
            last_fetched_epoch: i32::read(buf)?,
            log_start_offset: i64::read(buf)?,
            partition_max_bytes: i32::read(buf)?,
            tagged_fields: TaggedFields::read(buf)?,
        })
    }
}

#[derive(Debug, PartialEq, Default)]
pub struct FetchTopicV16 {
    pub topic_id: Uuid,
    pub partitions: CompactArray<FetchPartitionV16>,
    pub tagged_fields: TaggedFields,
}

impl KafkaSerializable for FetchTopicV16 {
    fn write(&self, buf: &mut impl BufMut) {
        self.topic_id.write(buf);
        self.partitions.write(buf);
        self.tagged_fields.write(buf);
    }
}

impl KafkaDeserializable for FetchTopicV16 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            topic_id: Uuid::read(buf)?,
            partitions: CompactArray::<FetchPartitionV16>::read(buf)?,
            tagged_fields: TaggedFields::read(buf)?,
        })
    }
}

#[derive(Debug, PartialEq, Default)]
pub struct ForgottenTopicV16 {
    pub topic_id: Uuid,
    pub partitions: CompactArray<i32>,
    pub tagged_fields: TaggedFields,
}

impl KafkaSerializable for ForgottenTopicV16 {
    fn write(&self, buf: &mut impl BufMut) {
        self.topic_id.write(buf);
        self.partitions.write(buf);
        self.tagged_fields.write(buf);
    }
}

impl KafkaDeserializable for ForgottenTopicV16 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            topic_id: Uuid::read(buf)?,
            partitions: CompactArray::<i32>::read(buf)?,
            tagged_fields: TaggedFields::read(buf)?,
        })
    }
}

#[derive(Debug, PartialEq, Default)]
pub struct FetchRequestV16 {
    // pub cluster_id: NullableString,
    // pub replica_id: i32,
    pub max_wait_ms: i32,
    pub min_bytes: i32,
    pub max_bytes: i32,
    pub isolation_level: i8,
    pub session_id: i32,
    pub session_epoch: i32,
    pub topics: CompactArray<FetchTopicV16>,
    // pub tagged_fields_zero: TaggedFields,
    // pub forgotten_topics_data: CompactArray<ForgottenTopicV16>,
    // pub tagged_fields_one: TaggedFields,
    // pub rack_id: CompactString,
    // pub tagged_fields_two: TaggedFields,
}

impl KafkaSerializable for FetchRequestV16 {
    fn write(&self, buf: &mut impl BufMut) {
        // self.cluster_id.write(buf);
        // self.replica_id.write(buf);
        self.max_wait_ms.write(buf);
        self.min_bytes.write(buf);
        self.max_bytes.write(buf);
        self.isolation_level.write(buf);
        self.session_id.write(buf);
        self.session_epoch.write(buf);
        self.topics.write(buf);
        // self.tagged_fields_zero.write(buf);
        // self.forgotten_topics_data.write(buf);
        // self.tagged_fields_one.write(buf);
        // self.rack_id.write(buf);
        // self.tagged_fields_two.write(buf);
    }
}

impl KafkaDeserializable for FetchRequestV16 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        let max_wait_ms = i32::read(buf)?;
        let min_bytes = i32::read(buf)?;
        let max_bytes = i32::read(buf)?;
        let isolation_level = i8::read(buf)?;
        let session_id = i32::read(buf)?;
        let session_epoch = i32::read(buf)?;
        let topics = CompactArray::<FetchTopicV16>::read(buf)?;
        // // let tagged_fields_zero = TaggedFields::default(); //TaggedFields::read(buf)?;
        // let tagged_fields_zero = TaggedFields::read(buf)?;
        // // let forgotten_topics_data = CompactArray::default(); //CompactArray::<ForgottenTopicV16>::read(buf)?;
        // let forgotten_topics_data = CompactArray::<ForgottenTopicV16>::read(buf)?;
        // // let tagged_fields_one = TaggedFields::default(); //TaggedFields::read(buf)?;
        // let tagged_fields_one = TaggedFields::read(buf)?;
        // // let rack_id = CompactString::default(); //CompactString::read(buf)?;
        // let rack_id = CompactString::read(buf)?;
        // // let tagged_fields_two = TaggedFields::default(); //TaggedFields::read(buf)?;
        // let tagged_fields_two = TaggedFields::read(buf)?;
        Ok(Self {
            // cluster_id: NullableString::read(buf)?,
            // replica_id: i32::read(buf)?,
            max_wait_ms,
            min_bytes,
            max_bytes,
            isolation_level,
            session_id,
            session_epoch,
            topics,
            // tagged_fields_zero,
            // forgotten_topics_data,
            // tagged_fields_one,
            // rack_id,
            // tagged_fields_two,
        })
    }
}

//======================================================================//
// FetchResponse V16 Structures
//======================================================================//

#[derive(Debug, PartialEq, Default, Clone)]
pub struct AbortedTransactionV16 {
    pub producer_id: i64,
    pub first_offset: i64,
    pub tagged_fields: TaggedFields,
}

impl KafkaSerializable for AbortedTransactionV16 {
    fn write(&self, buf: &mut impl BufMut) {
        self.producer_id.write(buf);
        self.first_offset.write(buf);
        self.tagged_fields.write(buf);
    }
}

impl KafkaDeserializable for AbortedTransactionV16 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            producer_id: i64::read(buf)?,
            first_offset: i64::read(buf)?,
            tagged_fields: TaggedFields::read(buf)?,
        })
    }
}

#[derive(Debug, PartialEq, Default, Clone)]
pub struct EpochEndOffsetV16 {
    pub epoch: i32,
    pub end_offset: i64,
    pub tagged_fields: TaggedFields,
}

impl KafkaSerializable for EpochEndOffsetV16 {
    fn write(&self, buf: &mut impl BufMut) {
        self.epoch.write(buf);
        self.end_offset.write(buf);
        self.tagged_fields.write(buf);
    }
}

impl KafkaDeserializable for EpochEndOffsetV16 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            epoch: i32::read(buf)?,
            end_offset: i64::read(buf)?,
            tagged_fields: TaggedFields::read(buf)?,
        })
    }
}

#[derive(Debug, PartialEq, Default, Clone)]
pub struct LeaderIdAndEpochV16 {
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub tagged_fields: TaggedFields,
}

impl KafkaSerializable for LeaderIdAndEpochV16 {
    fn write(&self, buf: &mut impl BufMut) {
        self.leader_id.write(buf);
        self.leader_epoch.write(buf);
        self.tagged_fields.write(buf);
    }
}

impl KafkaDeserializable for LeaderIdAndEpochV16 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            leader_id: i32::read(buf)?,
            leader_epoch: i32::read(buf)?,
            tagged_fields: TaggedFields::read(buf)?,
        })
    }
}

#[derive(Debug, PartialEq, Default, Clone)]
pub struct SnapshotIdV16 {
    pub end_offset: i64,
    pub epoch: i32,
    pub tagged_fields: TaggedFields,
}

impl KafkaSerializable for SnapshotIdV16 {
    fn write(&self, buf: &mut impl BufMut) {
        self.end_offset.write(buf);
        self.epoch.write(buf);
        self.tagged_fields.write(buf);
    }
}

impl KafkaDeserializable for SnapshotIdV16 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            end_offset: i64::read(buf)?,
            epoch: i32::read(buf)?,
            tagged_fields: TaggedFields::read(buf)?,
        })
    }
}

#[derive(Debug, PartialEq, Default)]
pub struct PartitionDataV16 {
    pub partition_index: i32,
    pub error_code: i16,
    pub high_watermark: i64,
    pub last_stable_offset: i64,
    pub log_start_offset: i64,
    // pub diverging_epoch: EpochEndOffsetV16,
    // pub current_leader: LeaderIdAndEpochV16,
    // pub snapshot_id: SnapshotIdV16,
    pub aborted_transactions: CompactArray<AbortedTransactionV16>,
    pub preferred_read_replica: i32,
    pub records: NullableRecords,
    pub tagged_fields: TaggedFields,
}

impl KafkaSerializable for PartitionDataV16 {
    fn write(&self, buf: &mut impl BufMut) {
        self.partition_index.write(buf);
        self.error_code.write(buf);
        self.high_watermark.write(buf);
        self.last_stable_offset.write(buf);
        self.log_start_offset.write(buf);
        // self.diverging_epoch.write(buf);
        // self.current_leader.write(buf);
        // self.snapshot_id.write(buf);
        self.aborted_transactions.write(buf);
        self.preferred_read_replica.write(buf);
        self.records.write(buf);
        self.tagged_fields.write(buf);
    }
}

impl KafkaDeserializable for PartitionDataV16 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            partition_index: i32::read(buf)?,
            error_code: i16::read(buf)?,
            high_watermark: i64::read(buf)?,
            last_stable_offset: i64::read(buf)?,
            log_start_offset: i64::read(buf)?,
            // diverging_epoch: EpochEndOffsetV16::read(buf)?,
            // current_leader: LeaderIdAndEpochV16::read(buf)?,
            // snapshot_id: SnapshotIdV16::read(buf)?,
            aborted_transactions: CompactArray::<AbortedTransactionV16>::read(buf)?,
            preferred_read_replica: i32::read(buf)?,
            records: NullableRecords::read(buf)?,
            tagged_fields: TaggedFields::read(buf)?,
        })
    }
}

#[derive(Debug, PartialEq, Default)]
pub struct FetchableTopicResponseV16 {
    pub topic_id: Uuid,
    pub partitions: CompactArray<PartitionDataV16>,
    pub tagged_fields: TaggedFields,
}

impl KafkaSerializable for FetchableTopicResponseV16 {
    fn write(&self, buf: &mut impl BufMut) {
        self.topic_id.write(buf);
        self.partitions.write(buf);
        self.tagged_fields.write(buf);
    }
}

impl KafkaDeserializable for FetchableTopicResponseV16 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            topic_id: Uuid::read(buf)?,
            partitions: CompactArray::<PartitionDataV16>::read(buf)?,
            tagged_fields: TaggedFields::read(buf)?,
        })
    }
}

#[derive(Debug, PartialEq, Default)]
pub struct FetchResponseV16 {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub session_id: i32,
    pub responses: CompactArray<FetchableTopicResponseV16>,
    pub tagged_fields: TaggedFields,
}

impl KafkaSerializable for FetchResponseV16 {
    fn write(&self, buf: &mut impl BufMut) {
        self.throttle_time_ms.write(buf);
        self.error_code.write(buf);
        self.session_id.write(buf);
        self.responses.write(buf);
        self.tagged_fields.write(buf);
    }
}

impl KafkaDeserializable for FetchResponseV16 {
    fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
        Ok(Self {
            throttle_time_ms: i32::read(buf)?,
            error_code: i16::read(buf)?,
            session_id: i32::read(buf)?,
            responses: CompactArray::<FetchableTopicResponseV16>::read(buf)?,
            tagged_fields: TaggedFields::read(buf)?,
        })
    }
}

fn build_fetchable_topic_response(fetch_topic: &FetchTopicV16, metadata: &MetadataFile) -> FetchableTopicResponseV16 {
    // let mut topic_name = None;
    // let mut partition_id = None;
    for topic_record in metadata.get_topics() {
        if topic_record.uuid == fetch_topic.topic_id {
            // topic_name = Some(topic_record.topic_name.clone());

            for partition_record in metadata.get_topic_partitions(&fetch_topic.topic_id) {
                eprintln!("pr: {:?}", partition_record);
                match read_partition_metadata(topic_record.topic_name.clone(), partition_record.partition_id) {
                    Ok(partition_metadata) => { eprintln!("{:?}", partition_metadata); }
                    Err(e) => { eprintln!("{:?}", e); }
                }
            }


            // partition_id = Some(0);
            break;
        }
    }

        let topics: Vec<_> = metadata.get_topics().collect();
        let error_code = if topics.iter().any(|tr| tr.uuid == fetch_topic.topic_id) { 0 } else { 100 };
        // let error_code = if metadata
        //     .get_topics()
        //     .filter(|t| t.uuid == fetch_topic.topic_id)
        //     .count() > 0 { 0 } else { 100 };

        let partition_data = PartitionDataV16 {
            partition_index: 0,
            error_code,
            ..Default::default()
        };

        // let mut partition_data = PartitionDataV16::default();
        // partition_data.partition_index = 0;
        // partition_data.error_code = 100;

        let mut topic_response = FetchableTopicResponseV16::default();
        topic_response.partitions.push(partition_data);
        topic_response.topic_id = fetch_topic.topic_id;
        topic_response
}

pub fn handle_fetch_request(request_header: &RequestHeaderV2, bytes: &mut Bytes) -> Bytes {
    let fetch_request = FetchRequestV16::read(bytes).unwrap();
    for topic in &fetch_request.topics.0 {
        eprintln!("ft: {:?}", topic.topic_id);
    }
// eprintln!("{:?}", fetch_request);
    // Load the metadata
    let metadata = read_cluster_metadata().unwrap();
// eprintln!("num_record_batches: {}", metadata.record_batches.len());
// for rb in &metadata.record_batches {
//     // eprintln!("{:?}\t\t", rb);
// }
    let topics = metadata.get_topics();
    for topic in topics {
        eprintln!("mt: {}", topic.uuid);
    }

    let response_header = ResponseHeaderV1 {
        correlation_id: request_header.correlation_id,
        tagged_fields: TaggedFields::default(),
    };

    let mut responses = CompactArray::default();
    for fetch_topic in fetch_request.topics.0 {
        let topic_response = build_fetchable_topic_response(&fetch_topic, &metadata);
        // let partition_data = PartitionDataV16 {
        //     partition_index: 0,
        //     error_code: 100,
        //     ..Default::default()
        // };

        // // let mut partition_data = PartitionDataV16::default();
        // // partition_data.partition_index = 0;
        // // partition_data.error_code = 100;

        // let mut topic_response = FetchableTopicResponseV16::default();
        // topic_response.partitions.push(partition_data);
        // topic_response.topic_id = fetch_topic.topic_id;

        responses.push(topic_response);
    }
    let response_body = FetchResponseV16 {
        throttle_time_ms: 0,
        error_code: 0,
        session_id: 0,
        responses,
        tagged_fields: TaggedFields::default(),
    };
    let mut buf_mut = BytesMut::new();
    response_header.write(&mut buf_mut);
    response_body.write(&mut buf_mut);
    buf_mut.freeze()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::tests::helpers::round_trip;

    #[test]
    fn test_fetch_request_v16_round_trip() {
        let topic_id1 = Uuid::new_v4();
        // let topic_id2 = Uuid::new_v4();

        let request = FetchRequestV16 {
            // cluster_id: NullableString(Some("test-cluster".to_string())),
            // replica_id: 1,
            max_wait_ms: 5000,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            isolation_level: 0,
            session_id: 12345,
            session_epoch: 6,
            topics: CompactArray(vec![FetchTopicV16 {
                topic_id: topic_id1,
                partitions: CompactArray(vec![
                    FetchPartitionV16 {
                        partition: 0,
                        fetch_offset: 1000,
                        ..Default::default()
                    },
                    FetchPartitionV16 {
                        partition: 1,
                        fetch_offset: 2000,
                        ..Default::default()
                    },
                ]),
                ..Default::default()
            }]),
            // forgotten_topics_data: CompactArray(vec![ForgottenTopicV16 {
            //     topic_id: topic_id2,
            //     partitions: CompactArray(vec![0, 1]),
            //     ..Default::default()
            // }]),
            // rack_id: CompactString("rack1".to_string()),
            // ..Default::default()
        };

        round_trip(request);
    }

    #[test]
    fn test_fetch_response_v16_round_trip() {
        let topic_id1 = Uuid::new_v4();
        let record_bytes = Bytes::from_static(b"\x00\x01\x02\x03hello kafka");

        let response = FetchResponseV16 {
            throttle_time_ms: 100,
            error_code: 0,
            session_id: 12345,
            responses: CompactArray(vec![FetchableTopicResponseV16 {
                topic_id: topic_id1,
                partitions: CompactArray(vec![
                    // A partition with an error
                    PartitionDataV16 {
                        partition_index: 0,
                        error_code: 1, // OFFSET_OUT_OF_RANGE
                        ..Default::default()
                    },
                    // A partition with data
                    PartitionDataV16 {
                        partition_index: 1,
                        error_code: 0,
                        high_watermark: 3000,
                        last_stable_offset: 2990,
                        records: NullableRecords(Some(record_bytes)),
                        aborted_transactions: CompactArray(vec![AbortedTransactionV16 {
                            producer_id: 99,
                            first_offset: 2100,
                            ..Default::default()
                        }]),
                        ..Default::default()
                    },
                ]),
                ..Default::default()
            }]),
            ..Default::default()
        };

        round_trip(response);
    }
}
