// src/protocol/messages/fetch.rs

use crate::metadata::{read_cluster_metadata, read_partition_metadata_as_bytes};

use anyhow::Result;
use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::{
    fetch_response::{FetchableTopicResponse, PartitionData},
    FetchRequest, FetchResponse, RequestHeader, ResponseHeader,
};
use kafka_protocol::protocol::Encodable;

pub fn handle_fetch_request(
    request_header: &RequestHeader,
    request: &FetchRequest,
) -> Result<Bytes> {
    let metadata = read_cluster_metadata().unwrap();

    let mut responses = Vec::new();
    let error_code = 0;
    for fetch_topic in &request.topics {
        let topic_id = fetch_topic.topic_id;
        let mut partitions = Vec::new();
        for fetch_partition in &fetch_topic.partitions {
            let mut partition_error = 0;
            let partition_index = fetch_partition.partition;
            let mut records: Option<Bytes> = None;

            // For simplicity we will only utilize the first record.
            match metadata.get_topics().find(|&tr| tr.uuid == topic_id) {
                Some(topic_record) => {
                    let topic_name = &topic_record.topic_name;
                    let topic_partition_ids: Vec<i32> = metadata
                        .get_topic_partitions(&topic_record.uuid)
                        .map(|pr| pr.partition_id)
                        .collect();

                    for partition_index in topic_partition_ids {
                        if let Ok(partition_metadata_bytes) =
                            read_partition_metadata_as_bytes(topic_name, partition_index)
                        {
                            match records {
                                Some(bytes) => {
                                    let mut bytes_mut = bytes.try_into_mut().unwrap();
                                    bytes_mut.extend_from_slice(&partition_metadata_bytes);
                                    records = Some(bytes_mut.freeze());
                                }
                                None => {
                                    records = Some(partition_metadata_bytes);
                                }
                            }
                        }
                    }
                }
                None => {
                    partition_error = 100;
                }
            }
            partitions.push(
                PartitionData::default()
                    .with_error_code(partition_error)
                    .with_partition_index(partition_index)
                    .with_records(records),
            );
        }
        responses.push(
            FetchableTopicResponse::default()
                .with_topic_id(topic_id)
                .with_partitions(partitions),
        );
    }

    let response_body = FetchResponse::default()
        .with_error_code(error_code)
        .with_responses(responses);

    let response_header =
        ResponseHeader::default().with_correlation_id(request_header.correlation_id);

    let mut buf_mut = BytesMut::new();
    response_header.encode(&mut buf_mut, 1)?;
    response_body.encode(&mut buf_mut, 16)?;
    Ok(buf_mut.freeze())
}
