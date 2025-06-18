use bincode::options;
use bincode::{self, Options};
use serde::{Deserialize, Serialize};
use std::result;

type Result<T> = result::Result<T, Box<dyn std::error::Error>>;

// Define the Traits
pub trait BigEndianSerializable {
    fn to_vec_big_endian(&self) -> Result<Vec<u8>>;
}

pub trait BigEndianDeserializable: Sized {
    fn from_vec_big_endian<'de>(buf: &'de Vec<u8>) -> Result<Self>;
}

pub trait BigEndianBincode: BigEndianSerializable + BigEndianDeserializable {}

// Implement the Traits (using generics)
impl<T> BigEndianSerializable for T
where
    T: Serialize,
{
    fn to_vec_big_endian(&self) -> Result<Vec<u8>> {
        let s = options().with_big_endian().serialize(&self)?;
        Ok(s)
    }
}

impl<T> BigEndianDeserializable for T
where
    T: for<'de> Deserialize<'de>,
{
    fn from_vec_big_endian<'de>(buf: &'de Vec<u8>) -> Result<Self> {
        let s = options().with_big_endian().deserialize(buf)?;
        Ok(s)
    }
}

impl<T> BigEndianBincode for T where T: Serialize + for<'de> Deserialize<'de> {}

// Helper Functions
pub fn to_big_endian<T: BigEndianSerializable>(item: &T) -> Result<Vec<u8>> {
    item.to_vec_big_endian()
}

pub fn from_big_endian<'de, T: BigEndianDeserializable>(buf: &'de Vec<u8>) -> Result<T> {
    T::from_vec_big_endian(buf)
}
