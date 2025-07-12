// src/protocol/messages/describe_topic_partitions.rs

use crate::metadata::read_cluster_metadata;
use crate::protocol::error::KafkaError;
use crate::protocol::messages::header::ResponseHeaderV1;
use crate::protocol::traits::{KafkaDeserializable, KafkaSerializable};
use crate::protocol::types::{CompactArray, CompactString, TaggedFields};
use crate::protocol::RequestHeaderV2;
use bytes::{BufMut, Bytes, BytesMut};
use uuid::Uuid;

use anyhow::{Context, Result};
use kafka_protocol::messages::{
    DescribeTopicPartitionsRequest, DescribeTopicPartitionsResponse, RequestHeader, ResponseHeader,
};

//======================================================================//
// DescribeTopicPartitionsRequest V2
//======================================================================//

#[derive(Debug, PartialEq, Default, Clone)]
pub struct DescribeTopicPartitionsRequestTopicV2 {
    /// The topic name.
    pub name: CompactString,
    pub tagged_fields: TaggedFields,
}

#[derive(Debug, PartialEq, Default, Clone)]
pub struct DescribeTopicPartitionsRequestCursorV2 {
    /// The name of the topic to start the pagination from.
    pub topic_name: CompactString,
    /// The partition index to start the pagination from.
    pub partition_index: i32,
    pub tagged_fields: TaggedFields,
}

#[derive(Debug, PartialEq, Default)]
pub struct DescribeTopicPartitionsRequestV2 {
    /// The topics to fetch details for.
    pub topics: CompactArray<DescribeTopicPartitionsRequestTopicV2>,
    /// The maximum number of partitions included in the response.
    pub response_partition_limit: i32,
    /// The cursor to use for pagination.
    pub cursor: DescribeTopicPartitionsRequestCursorV2,
    pub tagged_fields: TaggedFields,
}

//======================================================================//
// DescribeTopicPartitionsResponse V2
//======================================================================//

#[derive(Debug, PartialEq, Default, Clone)]
pub struct DescribeTopicPartitionsResponsePartitionV2 {
    pub error_code: i16,
    pub partition_index: i32,
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub replica_nodes: CompactArray<i32>,
    pub isr_nodes: CompactArray<i32>,
    pub eligible_leader_replicas: CompactArray<i32>,
    pub last_known_leader_id: i32,
    pub tagged_fields: TaggedFields,
}

#[derive(Debug, PartialEq, Default, Clone)]
pub struct DescribeTopicPartitionsResponseTopicV2 {
    pub error_code: i16,
    pub name: CompactString,
    pub topic_id: uuid::Uuid,
    pub is_internal: bool,
    pub partitions: CompactArray<DescribeTopicPartitionsResponsePartitionV2>,
    pub topic_authorized_operations: i32,
    pub tagged_fields: TaggedFields,
}

#[derive(Debug, PartialEq, Default)]
pub struct DescribeTopicPartitionsResponseV2 {
    pub throttle_time_ms: i32,
    pub topics: CompactArray<DescribeTopicPartitionsResponseTopicV2>,
    pub next_cursor: i8,
    pub tagged_fields: TaggedFields,
}

// --- Serialization/Deserialization Impls ---

macro_rules! impl_kafka_message {
    ($name:ident, $($field:ident: $ty:ty),* $(,)*) => {
        impl KafkaSerializable for $name {
            fn write(&self, buf: &mut impl BufMut) {
                $(self.$field.write(buf);)*
            }
        }
        impl KafkaDeserializable for $name {
            fn read(buf: &mut Bytes) -> Result<Self, KafkaError> {
                Ok(Self {
                    $($field: <$ty>::read(buf)?),*
                })
            }
        }
    };
}

impl_kafka_message!(DescribeTopicPartitionsRequestTopicV2, name: CompactString, tagged_fields: TaggedFields);
impl_kafka_message!(DescribeTopicPartitionsRequestCursorV2, topic_name: CompactString, partition_index: i32, tagged_fields: TaggedFields);
impl_kafka_message!(DescribeTopicPartitionsRequestV2, topics: CompactArray<DescribeTopicPartitionsRequestTopicV2>, response_partition_limit: i32, cursor: DescribeTopicPartitionsRequestCursorV2, tagged_fields: TaggedFields);
// impl_kafka_message!(DescribeTopicPartitionsRequestV2, topics: CompactArray<DescribeTopicPartitionsRequestTopicV2>, response_partition_limit: i32, cursor: i8, tagged_fields: i8);
impl_kafka_message!(DescribeTopicPartitionsResponsePartitionV2, error_code: i16, partition_index: i32, leader_id: i32, leader_epoch: i32, replica_nodes: CompactArray<i32>, isr_nodes: CompactArray<i32>, eligible_leader_replicas: CompactArray<i32>, last_known_leader_id: i32, tagged_fields: TaggedFields);
impl_kafka_message!(DescribeTopicPartitionsResponseTopicV2, error_code: i16, name: CompactString, topic_id: uuid::Uuid, is_internal: bool, partitions: CompactArray<DescribeTopicPartitionsResponsePartitionV2>, topic_authorized_operations: i32, tagged_fields: TaggedFields);
// impl_kafka_message!(DescribeTopicPartitionsResponseV2, throttle_time_ms: i32, topics: CompactArray<DescribeTopicPartitionsResponseTopicV2>, tagged_fields: TaggedFields);
impl_kafka_message!(DescribeTopicPartitionsResponseV2, throttle_time_ms: i32, topics: CompactArray<DescribeTopicPartitionsResponseTopicV2>, next_cursor: i8, tagged_fields: TaggedFields);

pub fn handle_describe_topic_partitions_request(
    request_header: &RequestHeaderV2,
    bytes: &mut Bytes,
) -> Bytes {
    let describe_topic_partitions_request = DescribeTopicPartitionsRequestV2::read(bytes).unwrap();
    eprintln!("dtpr: {describe_topic_partitions_request:?}");

    // Load the metadata
    match read_cluster_metadata() {
        Ok(metadata) => {
            eprintln!("{metadata:?}")
        }
        Err(_) => {
            eprintln!("Load metadata failed")
        }
    }

    // Build the response body
    let mut topics = CompactArray::default();
    for topic in describe_topic_partitions_request.topics.0 {
        let topic_response = DescribeTopicPartitionsResponseTopicV2 {
            error_code: 3,
            name: topic.name,
            topic_id: Uuid::default(),
            ..Default::default()
        };

        // let mut topic_response = DescribeTopicPartitionsResponseTopicV2::default();
        // topic_response.error_code = 3; // UNKNOWN_TOPIC_OR_PARTITION
        // topic_response.name = topic.name;
        // topic_response.topic_id = Uuid::default();
        topics.push(topic_response);
    }

    let throttle_time_ms = 0;
    let next_cursor: i8 = -1;
    let tagged_fields = TaggedFields::default();
    let response_body = DescribeTopicPartitionsResponseV2 {
        throttle_time_ms,
        topics,
        next_cursor,
        tagged_fields,
    };

    let response_header = ResponseHeaderV1 {
        correlation_id: request_header.correlation_id,
        tagged_fields: TaggedFields::default(),
    };

    let mut buf_mut = BytesMut::new();
    response_header.write(&mut buf_mut);
    response_body.write(&mut buf_mut);
    buf_mut.freeze()
}

pub fn _handle_describe_topic_partitions_request(
    request_header: &RequestHeader,
    request_body: &DescribeTopicPartitionsRequest,
) -> Result<Bytes> {
    // let describe_topic_partitions_request = DescribeTopicPartitionsRequestV2::read(bytes).unwrap();
    // eprintln!("dtpr: {describe_topic_partitions_request:?}");

    // // Load the metadata
    // match read_cluster_metadata() {
    //     Ok(metadata) => {
    //         eprintln!("{metadata:?}")
    //     }
    //     Err(_) => {
    //         eprintln!("Load metadata failed")
    //     }
    // }

    // // Build the response body
    // let mut topics = CompactArray::default();
    // for topic in describe_topic_partitions_request.topics.0 {
    //     let topic_response = DescribeTopicPartitionsResponseTopicV2 {
    //         error_code: 3,
    //         name: topic.name,
    //         topic_id: Uuid::default(),
    //         ..Default::default()
    //     };

    //     // let mut topic_response = DescribeTopicPartitionsResponseTopicV2::default();
    //     // topic_response.error_code = 3; // UNKNOWN_TOPIC_OR_PARTITION
    //     // topic_response.name = topic.name;
    //     // topic_response.topic_id = Uuid::default();
    //     topics.push(topic_response);
    // }

    // let throttle_time_ms = 0;
    // let next_cursor: i8 = -1;
    // let tagged_fields = TaggedFields::default();
    // let response_body = DescribeTopicPartitionsResponseV2 {
    //     throttle_time_ms,
    //     topics,
    //     next_cursor,
    //     tagged_fields,
    // };

    // let response_header = ResponseHeaderV1 {
    //     correlation_id: request_header.correlation_id,
    //     tagged_fields: TaggedFields::default(),
    // };

    let mut buf_mut = BytesMut::new();
    // response_header.write(&mut buf_mut);
    // response_body.write(&mut buf_mut);
    Ok(buf_mut.freeze())
}

// --- Unit Tests ---
// #[cfg(test)]
// mod tests {
//     use super::*;
//     use crate::protocol::tests::helpers::round_trip;

//     #[test]
//     fn test_describe_topic_partitions_v2_round_trip() {
//         // Test the request
//         let request = DescribeTopicPartitionsRequestV2 {
//             topics: CompactArray(vec![DescribeTopicPartitionsRequestTopicV2 {
//                 name: CompactString("topic-1".to_string()),
//                 ..Default::default()
//             }]),
//             response_partition_limit: 1000,
//             cursor: DescribeTopicPartitionsRequestCursorV2 {
//                 topic_name: CompactString("topic-1".to_string()),
//                 partition_index: 0,
//                 ..Default::default()
//             },
//             ..Default::default()
//         };
//         round_trip(request);

//         // Test the response
//         let response = DescribeTopicPartitionsResponseV2 {
//             throttle_time_ms: 50,
//             topics: CompactArray(vec![DescribeTopicPartitionsResponseTopicV2 {
//                 error_code: 0,
//                 name: CompactString("topic-1".to_string()),
//                 topic_id: uuid::Uuid::new_v4(),
//                 is_internal: false,
//                 partitions: CompactArray(vec![DescribeTopicPartitionsResponsePartitionV2 {
//                     error_code: 0,
//                     partition_index: 0,
//                     leader_id: 1,
//                     leader_epoch: 10,
//                     replica_nodes: CompactArray(vec![1, 2]),
//                     isr_nodes: CompactArray(vec![1, 2]),
//                     ..Default::default()
//                 }]),
//                 topic_authorized_operations: -2147483648, // All
//                 ..Default::default()
//             }]),
//             ..Default::default()
//         };
//         round_trip(response);
//     }
// }
