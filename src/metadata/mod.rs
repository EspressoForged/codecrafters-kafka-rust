// src/metadata/mod.rs

pub mod metadata_file;
pub mod record;
pub mod record_batch;

pub use metadata_file::{read_cluster_metadata, read_partition_metadata_as_bytes};
pub use record::{PartitionRecord, RecordType, TopicRecord};
pub use record_batch::{Record, RecordBatch};
