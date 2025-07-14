// src/api/mod.rs

//! This module contains all the business logic for handling Kafka API requests.
//!
//! Each sub-module corresponds to a specific `ApiKey` and contains a handler
//! function that processes the request and returns a response.

// Declare the modules for each API handler.
mod api_versions;
mod describe_topic_partitions;
mod fetch;

// Re-export the public handler functions for easy access from other parts of the application.
pub use api_versions::handle_api_versions_request;
pub use describe_topic_partitions::handle_describe_topic_partitions_request;
pub use fetch::handle_fetch_request;
