// src/metadata/metdata.rs

use std::{fs::File, io::Read};

use bytes::{Buf, Bytes};
use uuid::Uuid;

use crate::{
    metadata::{error::PrimitiveError, primitives::FromKafkaBytes},
    metadata::{PartitionRecord, RecordBatch, TopicRecord},
};

#[derive(Debug)]
pub struct MetadataFile {
    pub record_batches: Vec<RecordBatch>,
}

impl FromKafkaBytes for MetadataFile {
    fn from_kafka_bytes(bytes: &mut Bytes) -> Result<Self, PrimitiveError> {
        let mut record_batches = Vec::new();
        while bytes.has_remaining() {
            let record_batch = RecordBatch::from_kafka_bytes(bytes)?;
            record_batches.push(record_batch);
        }
        Ok(Self { record_batches })
    }
}

fn read_metadata_bytes(path: String) -> Result<Bytes, PrimitiveError> {
    let mut file = File::open(path)?;
    let mut buffer = Vec::new();
    file.read_to_end(&mut buffer)?;

    Ok(Bytes::from(buffer))
}

pub fn read_partition_metadata(
    topic_name: &str,
    partition_id: i32,
) -> Result<MetadataFile, PrimitiveError> {
    let path =
        format!("/tmp/kraft-combined-logs/{topic_name}-{partition_id}/00000000000000000000.log");
    let mut bytes = read_metadata_bytes(path)?;
    MetadataFile::from_kafka_bytes(&mut bytes)
}

pub fn read_partition_metadata_as_bytes(
    topic_name: &str,
    partition_id: i32,
) -> Result<Bytes, PrimitiveError> {
    let path =
        format!("/tmp/kraft-combined-logs/{topic_name}-{partition_id}/00000000000000000000.log");
    read_metadata_bytes(path)
}

pub fn read_cluster_metadata() -> Result<MetadataFile, PrimitiveError> {
    let path = "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log".to_string();
    let mut bytes = read_metadata_bytes(path)?;
    MetadataFile::from_kafka_bytes(&mut bytes)
}

impl MetadataFile {
    pub fn get_topics(&self) -> impl Iterator<Item = &TopicRecord> {
        self.record_batches
            .iter()
            .flat_map(|x| &x.records)
            .filter_map(|x| x.value.try_get_topic())
    }

    pub fn get_topic_partitions<'a>(
        &'a self,
        topic_uuid: &'a Uuid,
    ) -> impl Iterator<Item = &'a PartitionRecord> + 'a {
        self.record_batches
            .iter()
            .flat_map(|x| &x.records)
            .filter_map(|x| x.value.try_get_topic_partition(topic_uuid))
    }
}
