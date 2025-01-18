use std::io::{Cursor, Read, Write};
use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};

#[derive(Clone, Debug)]
pub struct RequestHeaderV2 {
    pub message_size: i32,
    pub request_api_key: i16,
    pub request_api_version: i16,
    pub correlation_id: i32,
    pub client_id: Option<String>,
}

impl From<&mut Cursor<&[u8]>> for RequestHeaderV2 {
    fn from(rdr: &mut Cursor<&[u8]>) -> Self {
        let message_size = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
        let request_api_key = ReadBytesExt::read_i16::<BigEndian>(rdr).unwrap();
        let request_api_version = ReadBytesExt::read_i16::<BigEndian>(rdr).unwrap();
        let correlation_id = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();

        let client_id_len = ReadBytesExt::read_i16::<BigEndian>(rdr).unwrap();
        let client_id = if client_id_len >= 0 {
            let mut client_id_buffer = Vec::new();
                for _ in 0..client_id_len {
                    client_id_buffer.push(ReadBytesExt::read_u8(rdr).unwrap());
                }
            Some(String::from_utf8(client_id_buffer).unwrap())
        } else {
            None
        };

        RequestHeaderV2 {
            message_size,
            request_api_key,
            request_api_version,
            correlation_id,
            client_id,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ResponseHeaderV1 {
    pub message_size: i32,
    pub correlation_id: i32,
}

impl ResponseHeaderV1 {
    pub fn new(correlation_id: i32) -> Self {
        Self {
            message_size: 0,
            correlation_id,
        }
    }
}

impl From<ResponseHeaderV1> for Vec<u8> {
    fn from(val: ResponseHeaderV1) -> Self { 
        let mut output = Vec::new();
        WriteBytesExt::write_i32::<BigEndian>(&mut output, val.message_size).unwrap();
        WriteBytesExt::write_i32::<BigEndian>(&mut output, val.correlation_id).unwrap();
        output
    }
}

#[derive(Clone, Debug)]
pub struct ApiVersionsResponseV4 {
    pub header: ResponseHeaderV1,
    pub error_code: i16,
    pub api_keys: Vec<(i16, i16, i16)>,
    pub throttle_time_ms: i32,
}

impl ApiVersionsResponseV4 {
    pub fn new(correlation_id: i32) -> ApiVersionsResponseV4 {
        ApiVersionsResponseV4 {
            header: ResponseHeaderV1::new(correlation_id),
            error_code: 0,
            api_keys: Vec::new(),
            throttle_time_ms: 0,
        }
    }
}

impl From<ApiVersionsResponseV4> for Vec<u8> {
    fn from(val: ApiVersionsResponseV4) -> Self { 
        let mut output = Vec::from(val.header);
        WriteBytesExt::write_i16::<BigEndian>(&mut output, val.error_code).unwrap();
        WriteBytesExt::write_i8(&mut output, (val.api_keys.len() + 1) as i8).unwrap();   // num api_keys + 1
        for api_key in val.api_keys {
            WriteBytesExt::write_i16::<BigEndian>(&mut output, api_key.0).unwrap();
            WriteBytesExt::write_i16::<BigEndian>(&mut output, api_key.1).unwrap();
            WriteBytesExt::write_i16::<BigEndian>(&mut output, api_key.2).unwrap();
            WriteBytesExt::write_i8(&mut output, 0).unwrap();    // TAG_BUFFER length
        }
        WriteBytesExt::write_i32::<BigEndian>(&mut output, val.throttle_time_ms).unwrap();
        WriteBytesExt::write_i8(&mut output, 0).unwrap();    // TAG_BUFFER length
        output
    }
}

// #[derive(Clone, Debug)]
// pub struct DescribeTopicPartitionsRequestV0 {
//     header: RequestHeaderV2,
//     topics: Vec<String>,
//     response_partition_limit: i32,
//     cursor: (String, i32),
// }

// #[derive(Clone, Debug)]
// pub struct DescribeTopicPartitionsResponseV0 {
//     header: ResponseHeaderV1,
//     throttle_time_ms: i32,
//     topics: Vec<(i16, String, Vec<u8>, i8, (i16, i32, i32, i32, i32, i32, i32, i32, i32), i32)>,
//     next_cursor: (String, i32),
// }