// src/protocol/traits.rs
use std::io::{Cursor, Write};

use crate::protocol::error::ProtocolError;

pub trait Decodable: Sized {
    fn decode(buffer: &mut Cursor<&[u8]>, version: i16) -> Result<Self, ProtocolError>;
}

pub trait Encodable {
    fn encode<W: Write>(&self, buffer: &mut W, version: i16) -> Result<(), ProtocolError>;

    fn encode_to_vec(&self, version: i16) -> Result<Vec<u8>, ProtocolError> {
        let mut buffer = Vec::new();
        self.encode(&mut buffer, version)?;
        Ok(buffer)
    }
}
