// src/protocol/handlers.rs

use std::io::{Cursor, Read, Write};

use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};

use crate::{
    protocol::traits::BigEndianSerializable, ApiVersionsResponseV4,
    DescribeTopicPartitionsRequestV0, DescribeTopicPartitionsRequestV0Body,
    DescribeTopicPartitionsResponseV0, RequestHeaderV2, ResponseHeaderV1, TopicStruct,
};

pub fn handle_api_versions_request(
    request_header: &RequestHeaderV2,
    rdr: &mut Cursor<&[u8]>,
) -> Vec<u8> {
    // let mut output = Vec::new();

    let client_sw_version_len = ReadBytesExt::read_i16::<BigEndian>(rdr).unwrap();
    let _client_sw_version_id = if client_sw_version_len >= 0 {
        let mut client_sw_version_id_buffer = Vec::new();
        for _ in 0..client_sw_version_len {
            client_sw_version_id_buffer.push(ReadBytesExt::read_u8(rdr).unwrap());
        }
        Some(String::from_utf8(client_sw_version_id_buffer).unwrap())
    } else {
        None
    };
    // println!("cswvid: {:?}", client_sw_version_id);
    // println!("rdr: {:?}", rdr);

    let mut response = ApiVersionsResponseV4::new(request_header.correlation_id);
    if request_header.request_api_version > 4 || request_header.request_api_version < 0 {
        response.error_code = 35;
    } else {
        response.api_keys.push((18, 0, 4));
        response.api_keys.push((75, 0, 0));
        response.api_keys.push((1, 0, 16));
        response.header.message_size = (7 * response.api_keys.len() + 12) as i32;
    }
    Vec::from(response)
}

pub fn handle_describe_topic_partitions_request(
    request_header: &RequestHeaderV2,
    rdr: &mut Cursor<&[u8]>,
) -> Vec<u8> {
    // println!("{:?}", request_header);
    // println!("{:?}", rdr);

    let mut request = DescribeTopicPartitionsRequestV0::from(request_header);
    request.body = DescribeTopicPartitionsRequestV0Body::from(&mut *rdr);
    // println!("request: {:?}", request);
    // println!("rdr: {:?}", &rdr);

    let mut response = DescribeTopicPartitionsResponseV0::new(request.header.correlation_id);
    let topic_struct: TopicStruct = TopicStruct {
        error_code: 3,
        name: request.body.topics[0].clone(),
        topic_id: Vec::from(&[0; 16]),
        is_internal: 0,
        partitions: Vec::new(),
        topic_authorized_operations: 0,
    };
    response.topics.push(topic_struct);
    // println!("response: {:?}", response);
    let mut output = Vec::from(response);
    output[3] = (output.len() - 4) as u8;
    output
}

pub fn handle_fetch_request(request_header: &RequestHeaderV2, rdr: &mut Cursor<&[u8]>) -> Vec<u8> {
    // println!("rh: {:?}", request_header);
    // println!("rdr: {:?}", rdr);

    let _ = ReadBytesExt::read_u8(rdr).unwrap();
    let _max_wait_ms = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
    let _min_bytes = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
    let _max_bytes = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
    let _isolation_level = ReadBytesExt::read_u8(rdr).unwrap();
    let session_id = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
    let _session_epoch = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
    let num_topics = ReadBytesExt::read_u8(rdr).unwrap().saturating_sub(1);
    // println!("nt: {num_topics}");
    let mut topic_responses = Vec::new();
    for _ in 0..num_topics {
        let topic_id = ReadBytesExt::read_u128::<BigEndian>(rdr).unwrap();
        let partition_count = ReadBytesExt::read_u8(rdr).unwrap().saturating_sub(1);
        for _ in 0..partition_count {
            let _partition = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
            let _current_leader_epoch = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
            let _fetch_offset = ReadBytesExt::read_i64::<BigEndian>(rdr).unwrap();
            let _last_fetched_epoch = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
            let _log_start_offset = ReadBytesExt::read_i64::<BigEndian>(rdr).unwrap();
            let _partition_max_bytes = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
            let _ = ReadBytesExt::read_u8(rdr).unwrap();
        }
        let _ = ReadBytesExt::read_u8(rdr).unwrap();
        topic_responses.append(&mut Vec::from(topic_id.to_be_bytes()));
        topic_responses.push(2); // partitions
        topic_responses.append(&mut vec![0, 0, 0, 0]); // index
        topic_responses.append(&mut Vec::from(100i16.to_be_bytes())); // error code
        topic_responses.append(&mut vec![0, 0, 0, 0, 0, 0, 0, 0]);
        topic_responses.append(&mut vec![0, 0, 0, 0, 0, 0, 0, 0]);
        topic_responses.append(&mut vec![0, 0, 0, 0, 0, 0, 0, 0]);
        topic_responses.push(0);
        topic_responses.append(&mut vec![0, 0, 0, 0]);
        topic_responses.push(1);
        topic_responses.push(0);
        topic_responses.push(0);

        // topic_responses.push(0 + 1);    // partitions
        // topic_responses.append(&mut vec![0, 0, 0, 0]); // partition index
        // topic_responses.append(&mut Vec::from(100i16.to_be_bytes())); // error code
    }
    //         let correlation_id = ReadBytesExt::read_i32::<BigEndian>(rdr).unwrap();
    // println!("rdr: {:?}", rdr);

    // println!("{:")
    let mut response_header = ResponseHeaderV1::new(request_header.correlation_id);
    let mut response_body = Vec::new();
    response_body.push(0); // tagged fields
    response_body.append(&mut vec![0, 0, 0, 0]); // throttle time
    response_body.append(&mut Vec::from([0, 0])); // error code
    response_body.append(&mut Vec::from(session_id.to_be_bytes())); // session id

    response_body.push(num_topics + 1); // tagged responses
    response_body.append(&mut topic_responses);
    response_body.push(0); // tagged fields

    response_header.message_size = 4 + response_body.len() as i32;
    // println!("sz: {}\trb: {}", request_header.message_size, response_body.len());
    let mut response = Vec::from(response_header);
    response.append(&mut response_body);
    // println!("len: {} \tresponse: {:2x?}", response.len(), response);

    response
}
