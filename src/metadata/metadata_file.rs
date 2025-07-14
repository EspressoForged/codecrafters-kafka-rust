// src/metadata/metdata.rs

use std::{
    fs::File,
    io::Read,
};

use bytes::{Buf, Bytes};
use uuid::Uuid;

use crate::{
    metadata::{PartitionRecord, RecordBatch, TopicRecord},
    metadata::primitives::{_KafkaDeserializable},
    // protocol::{KafkaDeserializable, KafkaError},
    protocol::KafkaError,
};

#[derive(Debug)]
pub struct MetadataFile {
    pub record_batches: Vec<RecordBatch>,
}

impl _KafkaDeserializable for MetadataFile {
    fn read(bytes: &mut Bytes) -> Result<Self, KafkaError> {
        let mut record_batches = Vec::new();
        while bytes.has_remaining() {
            let record_batch = RecordBatch::read(bytes)?;
            record_batches.push(record_batch);
        }
        Ok(Self { record_batches })
    }
}

fn read_metadata_bytes(path: String) -> Result<Bytes, KafkaError> {
    let mut file = File::open(path)?;
    let mut buffer = Vec::new();
    file.read_to_end(&mut buffer)?;

    Ok(Bytes::from(buffer))
}

pub fn read_partition_metadata(
    topic_name: &str,
    partition_id: i32,
) -> Result<MetadataFile, KafkaError> {
    let path = format!(
        "/tmp/kraft-combined-logs/{topic_name}-{partition_id}/00000000000000000000.log"
    );
    let mut bytes = read_metadata_bytes(path)?;
    MetadataFile::read(&mut bytes)
}

pub fn read_partition_metadata_as_bytes(
    topic_name: &str,
    partition_id: i32,
) -> Result<Bytes, KafkaError> {
    let path = format!(
        "/tmp/kraft-combined-logs/{topic_name}-{partition_id}/00000000000000000000.log"
    );
    read_metadata_bytes(path)
}

pub fn read_cluster_metadata() -> Result<MetadataFile, KafkaError> {
    let path = "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log".to_string();
    let mut bytes = read_metadata_bytes(path)?;
    MetadataFile::read(&mut bytes)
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
