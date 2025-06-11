// src/storage.rs

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use byteorder::{BigEndian, ReadBytesExt};
use thiserror::Error;

#[derive(Error, Debug)]
pub enum StorageError {
    #[error("Failed to open log file at {path}")]
    FileOpen {
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    #[error("Failed to read from log file at {path}")]
    FileRead {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

/// A reader for a single Kafka partition log file.
pub struct LogReader {
    file: File,
    path: PathBuf,
}

impl LogReader {
    pub fn new(path: &Path) -> Result<Self, StorageError> {
        let file = File::open(path).map_err(|e| StorageError::FileOpen {
            path: path.to_path_buf(),
            source: e,
        })?;
        Ok(Self {
            file,
            path: path.to_path_buf(),
        })
    }

    /// Reads a sequence of full RecordBatches from the log file.
    ///
    /// The Kafka Fetch response's `records` field expects the raw bytes of the record batches.
    /// This function reads whole batches from the file until `max_bytes` is reached.
    pub fn read_record_batches(
        &mut self,
        offset: i64,
        max_bytes: i32,
    ) -> Result<Vec<u8>, StorageError> {
        self.file
            .seek(SeekFrom::Start(offset as u64))
            .map_err(|e| StorageError::FileRead {
                path: self.path.clone(),
                source: e,
            })?;

        let mut buffer = Vec::new();
        let mut total_bytes_read = 0;

        loop {
            if total_bytes_read >= max_bytes as usize {
                break;
            }

            if self.file.seek(SeekFrom::Current(8)).is_err() {
                break;
            }

            let batch_len = match self.file.read_i32::<BigEndian>() {
                Ok(len) => len,
                Err(_) => break,
            };

            // Go back to the start of the batch, now handling the Result.
            if self.file.seek(SeekFrom::Current(-12)).is_err() {
                // If we can't seek back, something is very wrong with the file/system.
                // We can't continue, so we break.
                break;
            }

            let total_batch_size = (12 + batch_len) as usize;

            if !buffer.is_empty() && (total_bytes_read + total_batch_size) > max_bytes as usize {
                // We need to seek back to the start of this batch so the next read can find it.
                // If this fails, we can't do much, but we still break.
                let _ = self
                    .file
                    .seek(SeekFrom::Current(-(total_batch_size as i64)));
                break;
            }

            let mut batch_buf = vec![0; total_batch_size];
            match self.file.read_exact(&mut batch_buf) {
                Ok(_) => {
                    buffer.extend_from_slice(&batch_buf);
                    total_bytes_read += total_batch_size;
                }
                Err(_) => break,
            }
        }

        Ok(buffer)
    }
}
