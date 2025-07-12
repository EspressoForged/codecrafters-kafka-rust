// src/protocol/messages/api_versions.rs

use anyhow::Result;
use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::{
    api_versions_response::ApiVersion, ApiVersionsResponse, RequestHeader, ResponseHeader,
};
use kafka_protocol::protocol::Encodable;

pub fn handle_api_versions_request(request_header: &RequestHeader) -> Result<Bytes> {
    let api_keys = vec![
        ApiVersion::default()
            .with_api_key(18)
            .with_min_version(0)
            .with_max_version(4),
        ApiVersion::default()
            .with_api_key(1)
            .with_min_version(0)
            .with_max_version(16),
        ApiVersion::default()
            .with_api_key(75)
            .with_min_version(0)
            .with_max_version(4),
    ];
    let error_code = if request_header.request_api_version == 4 {
        0
    } else {
        35
    };

    let response_body = ApiVersionsResponse::default()
        .with_api_keys(api_keys)
        .with_error_code(error_code);

    let response_header =
        ResponseHeader::default().with_correlation_id(request_header.correlation_id);

    let mut buf_mut = BytesMut::new();
    response_header.encode(&mut buf_mut, 0)?;
    response_body.encode(&mut buf_mut, 4)?;
    Ok(buf_mut.freeze())
}
