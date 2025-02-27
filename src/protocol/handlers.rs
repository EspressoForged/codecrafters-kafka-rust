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
    let output = Vec::from(response);

    output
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

pub fn handle_fetch_request(request_header: &RequestHeaderV2, _rdr: &mut Cursor<&[u8]>) -> Vec<u8> {
    // println!("rh: {:?}", request_header);
    // println!("rdr: {:?}", rdr);
    // println!("{:")
    let mut response_header = ResponseHeaderV1::new(request_header.correlation_id);
    let mut response_body = Vec::new();
    response_body.push(0); // tagged fields
    response_body.append(&mut vec![0, 0, 0, 0]); // throttle time
    response_body.append(&mut Vec::from([0, 0])); // error code
    response_body.append(&mut Vec::from([0, 0, 0, 0])); // session id

    response_body.push(0 + 1); // tagged responses
    response_body.push(0); // tagged fields

    response_header.message_size = 4 + response_body.len() as i32;
    // println!("sz: {}\trb: {}", request_header.message_size, response_body.len());
    let mut response = Vec::from(response_header);
    response.append(&mut response_body);
    // println!("len: {} \tresponse: {:2x?}", response.len(), response);

    response
}
