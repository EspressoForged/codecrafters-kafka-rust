// src/protocol/error.rs
use std::io;

use thiserror::Error;

#[derive(Error, Debug)]
pub enum ProtocolError {
    #[error("Incomplete message: failed to read all expected bytes")]
    Io(#[from] io::Error),

    #[error("Invalid string: not valid UTF-8")]
    InvalidString(#[from] std::string::FromUtf8Error),

    // Add this new variant to handle unsupported requests.
    #[error("Unsupported API key: {0}")]
    UnsupportedApiKey(i16),
}
