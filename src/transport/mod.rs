// src/transport/mod.rs

//! This module handles all connection-level network logic.
//!
//! It is responsible for framing, transport security (in the future), and managing
//! the byte stream to and from Kafka clients.

// Declare the `connection` module as part of the `transport` module.
mod connection;

// Re-export the public types so users can `use crate::transport::Connection`.
pub use connection::Connection;
