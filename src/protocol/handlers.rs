// src/protocol/handlers.rs
use std::io::Cursor;
use std::path::Path;

use base64::prelude::{Engine as _, BASE64_URL_SAFE_NO_PAD};

use crate::protocol::error::ProtocolError;
use crate::protocol::messages::{
    ApiVersionsResponseV4, DescribeTopicPartitionsRequestV0Body, DescribeTopicPartitionsResponseV0,
    FetchRequestV16, FetchResponseV16, FetchablePartitionResponseV16, FetchableTopicResponseV16,
    RequestHeaderV2, TopicResponseV0,
};
use crate::protocol::traits::{Decodable, Encodable};
use crate::storage::LogReader;

// Helper function to convert a Kafka topic_id (UUID) to a directory name.
fn topic_id_to_dir_name(topic_id: &[u8; 16]) -> String {
    BASE64_URL_SAFE_NO_PAD.encode(topic_id)
}

/// Handles an ApiVersionsRequest.
/// The response will list the API versions this server supports.
pub fn handle_api_versions_request(
    request_header: &RequestHeaderV2,
    _rdr: &mut Cursor<&[u8]>,
) -> Result<Vec<u8>, ProtocolError> {
    let mut response = ApiVersionsResponseV4::new(request_header.correlation_id);

    if request_header.request_api_version > 4 || request_header.request_api_version < 0 {
        response.error_code = 35; // UNSUPPORTED_VERSION
    } else {
        response.api_keys.push((18, 0, 4)); // ApiVersions
        response.api_keys.push((75, 0, 0)); // DescribeTopicPartitions
        response.api_keys.push((1, 0, 16)); // Fetch
    }

    response.encode_to_vec(request_header.request_api_version)
}

/// Handles a DescribeTopicPartitionsRequest.
/// This is a simplified handler that returns an error for any requested topic.
pub fn handle_describe_topic_partitions_request(
    request_header: &RequestHeaderV2,
    rdr: &mut Cursor<&[u8]>,
) -> Result<Vec<u8>, ProtocolError> {
    let request_body =
        DescribeTopicPartitionsRequestV0Body::decode(rdr, request_header.request_api_version)?;

    let mut response = DescribeTopicPartitionsResponseV0::new(request_header.correlation_id);

    for topic_name in request_body.topics {
        let topic_response = TopicResponseV0 {
            error_code: 3, // UnknownTopicOrPartition
            name: topic_name,
            is_internal: false,
            partitions: Vec::new(),
        };
        response.topics.push(topic_response);
    }

    response.encode_to_vec(request_header.request_api_version)
}

/// Handles a FetchRequest, servicing it by reading from log files on disk.
/// This implementation correctly handles empty, single, and multiple message scenarios.
pub fn handle_fetch_request(
    request_header: &RequestHeaderV2,
    rdr: &mut Cursor<&[u8]>,
) -> Result<Vec<u8>, ProtocolError> {
    let request_body = FetchRequestV16::decode(rdr, request_header.request_api_version)?;
    let mut response_topics = Vec::new();

    for req_topic in request_body.topics {
        let mut response_partitions = Vec::new();
        let topic_dir_name = topic_id_to_dir_name(&req_topic.topic_id);

        for req_partition in req_topic.partitions {
            let mut record_set = Vec::new();
            let mut error_code = 0; // 0 = NO_ERROR

            let log_path_str = format!(
                "/tmp/kafka-logs/{}/{}",
                topic_dir_name, req_partition.partition_index
            );
            let log_path = Path::new(&log_path_str);
eprintln!("name: {}\tindex: {}", topic_dir_name, req_partition.partition_index);
            if log_path.exists() {
                match LogReader::new(log_path) {
                    Ok(mut reader) => {
                        match reader.read_record_batches(
                            req_partition.fetch_offset,
                            req_partition.partition_max_bytes,
                        ) {
                            Ok(bytes) => record_set = bytes,
                            Err(_) => error_code = 2, // OFFSET_OUT_OF_RANGE
                        }
                    }
                    Err(_) => error_code = 3, // UNKNOWN_TOPIC_OR_PARTITION
                }
            } else {
                // If the log file doesn't exist, it's not an error in the Fetch protocol.
                // We simply return an empty record set for that partition, which is correct.
            }

            response_partitions.push(FetchablePartitionResponseV16 {
                partition_index: req_partition.partition_index,
                error_code,
                high_watermark: 0, // Placeholder
                record_set,
            });
        }

        response_topics.push(FetchableTopicResponseV16 {
            topic_id: req_topic.topic_id,
            partitions: response_partitions,
        });
    }

    let response = FetchResponseV16 {
        header: crate::protocol::messages::ResponseHeaderV1::new(request_header.correlation_id),
        throttle_time_ms: 0,
        error_code: 0,
        session_id: 0,
        topics: response_topics,
    };

    response.encode_to_vec(request_header.request_api_version)
}
