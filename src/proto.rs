#![allow(dead_code)]

use anyhow::{Context, Result};

pub struct RequestHeader {
    pub api_key: u16,
    pub api_version: u16,
    pub correlation_id: u32,
    pub client_id: Vec<u8>,
    pub tag_buffer: Vec<u8>,
}

impl RequestHeader {
    pub fn from_bytes(buf: &[u8]) -> Result<RequestHeader> {
        let api_key = u16::from_be_bytes(buf[0..2].try_into().context("invalid api key")?);
        let api_version = u16::from_be_bytes(buf[2..4].try_into().context("invalid api version")?);
        let correlation_id =
            u32::from_be_bytes(buf[4..8].try_into().context("invalid correlation_id")?);
        Ok(RequestHeader {
            api_key,
            api_version,
            correlation_id,
            client_id: vec![],
            tag_buffer: vec![],
        })
    }
}

pub struct ResponseHeader {
    pub correlation_id: u32,
}

impl ResponseHeader {
  pub fn to_bytes(&self) -> Vec<u8> {
    self.correlation_id.to_be_bytes().to_vec()
  }
}

pub struct Request {
  pub header: RequestHeader,
}

impl Request {
  pub fn from_bytes(buf: &[u8]) -> Result<Request> {
    let header = RequestHeader::from_bytes(&buf)?;
    Ok(Request { header })
  }
}

pub struct Response {
  pub header: ResponseHeader,
}

impl Response {
  pub fn to_bytes(&self) -> Vec<u8> {
    let mut buf = Vec::new();
    let header_bytes = self.header.to_bytes();
    buf.extend_from_slice(&(header_bytes.len() as u32).to_be_bytes());
    buf.extend_from_slice(&header_bytes);
    buf
  }
}
