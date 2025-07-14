// src/protocol/error.rs

use thiserror::Error;

use std::io;

#[derive(Error, Debug)]
pub enum KafkaError {
    /// Not enough bytes were available in the buffer to read a complete value.
    #[error("not enough bytes in buffer to read value")]
    InsufficientData,

    /// A `VARINT` or `UNSIGNED_VARINT` was detected to be longer than the
    /// maximum of 5 bytes that is allowed for a 32-bit value.
    #[error("varint is too long, it exceeds the maximum size")]
    VarintTooLong,

    /// A byte sequence that was expected to be a valid UTF-8 string was not.
    #[error("invalid UTF-8 sequence in string")]
    InvalidUtf8FromString(#[from] std::string::FromUtf8Error),
    
    #[error("invalid UTF-8 sequence in string")]
    InvalidUtf8FromStr(#[from] std::str::Utf8Error),

    /// A non-nullable `STRING` had a length of -1, which is reserved for
    /// nullable strings to indicate `null`.
    #[error("invalid length for a non-nullable string (length was -1)")]
    InvalidStringLength,

    /// A non-nullable `COMPACT_STRING` had a length of 0, which is reserved for
    /// nullable compact strings to indicate `null`.
    #[error("invalid length for a non-nullable compact string (length was 0)")]
    InvalidCompactStringLength,

    /// A non-nullable `COMPACT_ARRAY` had a length of 0, which is reserved for
    /// nullable compact arrays to indicate `null`.
    #[error("invalid length for a non-nullable array (length was 0)")]
    InvalidArrayLength,

    /// A `NULLABLE_STRING` had a length less than -1, which is not valid.
    #[error("invalid length for a nullable string (must be >= -1)")]
    InvalidNullableStringLength,

    /// A `NULLABLE_RECORDS` had a length less than 0, which is invalid.
    #[error("invalid length for nullable records (length was negative)")]
    InvalidRecordsLength,

    /// Some useful comment....
    #[error("invalid value for boolean, must be 0 or 1, but got {0}")]
    InvalidBooleanValue(i8),

    // io Error
    #[error("IO error: {0}")]
    Io(#[from] io::Error),
}
