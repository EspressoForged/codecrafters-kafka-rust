// src/metadata/record_batch.rs

use crate::metadata::{
    error::PrimitiveError,
    primitives::{FromKafkaBytes, UnsignedVarint, Varint},
    RecordType,
};

use bytes::{Buf, Bytes};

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

impl FromKafkaBytes for RecordBatch {
    fn from_kafka_bytes(bytes: &mut Bytes) -> Result<Self, PrimitiveError> {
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
            let record = Record::from_kafka_bytes(bytes)?;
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
    _length: Varint,
    _attributes: i8,
    _timestamp_delta: Varint,
    _offset_delta: Varint,
    _key_length: Varint,
    _key: Vec<u8>,
    _value_length: Varint,
    pub value: RecordType,
    _headers_length: UnsignedVarint,
}
impl FromKafkaBytes for Record {
    fn from_kafka_bytes(bytes: &mut Bytes) -> Result<Self, PrimitiveError> {
        let _length = Varint::from_kafka_bytes(bytes)?;
        let _attributes = bytes.get_i8();
        let _timestamp_delta = Varint::from_kafka_bytes(bytes)?;
        let _offset_delta = Varint::from_kafka_bytes(bytes)?;
        let _key_length = Varint::from_kafka_bytes(bytes)?;
        let mut _key = Vec::new();
        for _ in 0.._key_length.0 {
            _key.push(bytes.get_u8());
        }
        let _value_length = Varint::from_kafka_bytes(bytes)?;
        let value = RecordType::new(bytes, _value_length.0)?;
        let _headers_length = UnsignedVarint::from_kafka_bytes(bytes)?;

        Ok(Self {
            _length,
            _attributes,
            _timestamp_delta,
            _offset_delta,
            _key_length,
            _key,
            _value_length,
            value,
            _headers_length,
        })
    }
}
