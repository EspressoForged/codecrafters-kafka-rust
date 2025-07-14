// src/metadata/mod.rs

mod error;
pub mod metadata_file;
mod primitives;
pub mod record_batch;
pub mod record_types;

pub use metadata_file::{read_cluster_metadata, read_partition_metadata_as_bytes};
pub use record_batch::{Record, RecordBatch};
pub use record_types::{PartitionRecord, RecordType, TopicRecord};
