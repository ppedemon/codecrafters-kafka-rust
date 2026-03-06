use crate::{
    api::{ApiRequest, ApiResponse},
    header::{RequestHeaderV2, ResponseHeaderV0},
};
use anyhow::Result;

#[repr(i16)]
enum ErrorCode {
    Ok = 0,
    UnsupportedVersion = 35,
}

impl ErrorCode {
    fn as_i16(self) -> i16 {
        self as i16
    }
}

pub struct Request {
    header: RequestHeaderV2,
}

pub struct Response {
    header: ResponseHeaderV0,
    error_code: i16,
}

impl ApiRequest for Request {
    type Response = Response;

    fn parse(header: RequestHeaderV2, _: &[u8]) -> anyhow::Result<Self> {
        Ok(Request { header })
    }

    async fn exec(&self) -> anyhow::Result<Self::Response> {
        let header = ResponseHeaderV0 {
            correlation_id: self.header.correlation_id,
        };
        let error_code = if self.header.api_version <= 4 {
            ErrorCode::Ok
        } else {
            ErrorCode::UnsupportedVersion
        }
        .as_i16();
        Ok(Self::Response { header, error_code })
    }
}

impl ApiResponse for Response {
    fn serialize(&self) -> Vec<u8> {
        let buf_header = self.header.to_bytes();
        let mut buf = Vec::with_capacity(buf_header.len() + 2);
        buf.extend_from_slice(&buf_header);
        buf.extend_from_slice(&self.error_code.to_be_bytes());
        buf
    }
}
