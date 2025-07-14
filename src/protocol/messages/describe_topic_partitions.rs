// src/protocol/messages/describe_topic_partitions.rs

use crate::metadata::{read_cluster_metadata, PartitionRecord};

use anyhow::Result;
use bytes::{Bytes, BytesMut};
use kafka_protocol::{
    messages::{
        describe_topic_partitions_response::{
            DescribeTopicPartitionsResponsePartition, DescribeTopicPartitionsResponseTopic,
        },
        BrokerId, DescribeTopicPartitionsRequest, DescribeTopicPartitionsResponse, RequestHeader,
        ResponseHeader,
    },
    protocol::Encodable,
};
use uuid::Uuid;

pub fn handle_describe_topic_partitions_request(
    request_header: &RequestHeader,
    request_body: &DescribeTopicPartitionsRequest,
) -> Result<Bytes> {
    let metadata = read_cluster_metadata()?;
    let mut topics_response = vec![];
    for topic_req in &request_body.topics {
        let (mut partitions_response, mut error_code, mut topic_id) = (vec![], 0, Uuid::nil());
        if let Some(topic_record) = metadata
            .get_topics()
            .find(|t| t.topic_name == topic_req.name)
        {
            topic_id = topic_record.uuid;
            let partitions: Vec<&PartitionRecord> =
                metadata.get_topic_partitions(&topic_id).collect();

            if partitions.is_empty() {
                // Topic exists, but no partitions found for it.
                error_code = 3; // UnknownTopicOrPartition
            } else {
                for partition_record in partitions {
                    let replica_nodes: Vec<BrokerId> = partition_record
                        .replica_array
                        .0
                        // .inner()
                        .iter()
                        .map(|&id| BrokerId(id))
                        .collect();

                    let isr_nodes: Vec<BrokerId> = partition_record
                        .in_sync_replica_array
                        .0
                        // .inner()
                        .iter()
                        .map(|&id| BrokerId(id))
                        .collect();

                    partitions_response.push(
                        DescribeTopicPartitionsResponsePartition::default()
                            .with_partition_index(partition_record.partition_id)
                            .with_error_code(0)
                            .with_leader_id(BrokerId(partition_record.leader_id))
                            .with_leader_epoch(partition_record.leader_epoch)
                            .with_replica_nodes(replica_nodes)
                            .with_isr_nodes(isr_nodes),
                    );
                }
            }
        } else {
            // Topic doesn't exist.
            error_code = 3; // UnknownTopicOrPartition
        }

        topics_response.push(
            DescribeTopicPartitionsResponseTopic::default()
                .with_name(Some(topic_req.name.clone()))
                .with_topic_id(topic_id)
                .with_error_code(error_code)
                .with_partitions(partitions_response),
        );
    }

    let response_body = DescribeTopicPartitionsResponse::default()
        .with_throttle_time_ms(0)
        .with_topics(topics_response);

    let response_header =
        ResponseHeader::default().with_correlation_id(request_header.correlation_id);

    let mut buf = BytesMut::new();
    response_header.encode(&mut buf, 1)?;
    response_body.encode(&mut buf, 0)?;
    Ok(buf.freeze())
}
