// src/metadata/mod.rs

pub mod metadata;
pub mod record;
pub mod record_batch;

pub use metadata::read_cluster_metadata;
pub use record::{PartitionRecord, RecordType, TopicRecord};
pub use record_batch::{Record, RecordBatch};
