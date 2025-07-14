// src/metadata/error.rs

use std::{io, str};

use thiserror::Error;

#[derive(Error, Debug)]
pub enum PrimitiveError {
    /// Not enough bytes were available in the buffer to read a complete value.
    #[error("not enough bytes in buffer to read value")]
    InsufficientData,

    /// A `VARINT` or `UNSIGNED_VARINT` was detected to be longer than the
    /// maximum of 5 bytes that is allowed for a 32-bit value.
    #[error("varint is too long, it exceeds the maximum size")]
    VarintTooLong,

    /// A non-nullable `COMPACT_ARRAY` had a length of 0, which is reserved for
    /// nullable compact arrays to indicate `null`.
    #[error("invalid length for a non-nullable array (length was 0)")]
    InvalidCompactLength,

    /// The bytes representing a string were not valid UTF-8.
    #[error("data is not valid UTF-8")]
    InvalidUtf8String,

    /// The bytes representing a string were not valid UTF-8.
    #[error("data is not valid UTF-8")]
    InvalidUtf8StrBytes(#[from] str::Utf8Error),

    // io Error
    #[error("IO error: {0}")]
    Io(#[from] io::Error),
}
