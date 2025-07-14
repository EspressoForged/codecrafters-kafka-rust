// src/metadata/record_bacth.rs

use crate::{
    metadata::RecordType,
    metadata::primitives::{_KafkaDeserializable, _UnsignedVarint, _Varint},
    // protocol::{types::UnsignedVarint, KafkaDeserializable, KafkaError, KafkaSerializable, Varint},
    protocol::KafkaError,
};

// use crate::{metadata::record::RecordType, protocol::Varint};
use bytes::{Buf, Bytes};
// use crc32c::crc32c;

// TBD: Condense unused fields into a byte array for performance.
// TBD: CRC check
#[derive(Debug)]
pub struct RecordBatch {
    _base_offset: i64,
    _batch_length: i32,
    _partition_leader_epoch: i32,
    _magic_byte: i8,
    _crc: i32,
    _attributes: i16,
    _last_offset_delta: i32,
    _base_timestamp: i64,
    _max_timestamp: i64,
    _producer_id: i64,
    _producer_epoch: i16,
    _base_sequence: i32,
    pub records: Vec<Record>,
}

impl _KafkaDeserializable for RecordBatch {
    fn read(bytes: &mut Bytes) -> Result<Self, KafkaError> {
        let _base_offset = bytes.get_i64();
        let _batch_length = bytes.get_i32();
        let _partition_leader_epoch = bytes.get_i32();
        let _magic_byte = bytes.get_i8();
        let _crc = bytes.get_i32();
        let _attributes = bytes.get_i16();
        let _last_offset_delta = bytes.get_i32();
        let _base_timestamp = bytes.get_i64();
        let _max_timestamp = bytes.get_i64();
        let _producer_id = bytes.get_i64();
        let _producer_epoch = bytes.get_i16();
        let _base_sequence = bytes.get_i32();
        let records_length = bytes.get_i32();
        let mut records = vec![];
        for _ in 0..records_length {
            let record = Record::read(bytes)?;
            records.push(record);
        }
        Ok(Self {
            _base_offset,
            _batch_length,
            _partition_leader_epoch,
            _magic_byte,
            _crc,
            _attributes,
            _last_offset_delta,
            _base_timestamp,
            _max_timestamp,
            _producer_id,
            _producer_epoch,
            _base_sequence,
            records,
        })
    }
}

#[derive(Debug)]
pub struct Record {
    length: _Varint,
    attributes: i8,
    timestamp_delta: _Varint,
    offset_delta: _Varint,
    key_length: _Varint,
    key: Vec<u8>,
    value_length: _Varint,
    pub value: RecordType,
    headers_length: _UnsignedVarint,
}
impl _KafkaDeserializable for Record {
    fn read(bytes: &mut Bytes) -> Result<Self, KafkaError> {
        let length = _Varint::read(bytes)?;
        let attributes = bytes.get_i8();
        let timestamp_delta = _Varint::read(bytes)?;
        let offset_delta = _Varint::read(bytes)?;
        let key_length = _Varint::read(bytes)?;
        let mut key = Vec::new();
        for _ in 0..key_length.0 {
            key.push(bytes.get_u8());
        }
        let value_length = _Varint::read(bytes)?;
        let value = RecordType::new(bytes, value_length.0)?;
        let headers_length = _UnsignedVarint::read(bytes)?;

        Ok(Self {
            length,
            attributes,
            timestamp_delta,
            offset_delta,
            key_length,
            key,
            value_length,
            value,
            headers_length,
        })
    }
}

// impl KafkaSerializable for Record {
//     fn write(&self, bytes: &mut impl BufMut) {
//         self.length.write(bytes);
//         bytes.put_i8(self.attributes);
//         self.timestamp_delta.write(bytes);
//         self.offset_delta.write(bytes);
//         self.key_length.write(bytes);
//         bytes.put_slice(&self.key);
//         self.value_length.write(bytes);
//         self.value.write(bytes);
//         self.headers_length.write(bytes);
//     }
// }
