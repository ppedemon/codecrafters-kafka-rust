#![allow(dead_code)]
use anyhow::{Context, Result};

pub struct ResponseHeaderV0 {
    pub correlation_id: u32,
}

impl ResponseHeaderV0 {
    pub fn from_bytes(buf: &[u8]) -> Result<(ResponseHeaderV0, Vec<u8>)> {
        let correlation_id =
            u32::from_be_bytes(buf[0..4].try_into().context("invalid correlation id")?);
        Ok((ResponseHeaderV0 { correlation_id }, buf[4..].to_vec()))
    }
    pub fn to_bytes(&self) -> Vec<u8> {
        self.correlation_id.to_be_bytes().to_vec()
    }
}

pub struct RequestHeaderV2 {
    pub api_key: u16,
    pub api_version: u16,
    pub correlation_id: u32,
}

impl RequestHeaderV2 {
    pub fn from_bytes(buf: &[u8]) -> Result<(RequestHeaderV2, Vec<u8>)> {
        let api_key = u16::from_be_bytes(buf[0..2].try_into().context("invalid api key")?);
        let api_version = u16::from_be_bytes(buf[2..4].try_into().context("invalid api version")?);
        let correlation_id =
            u32::from_be_bytes(buf[4..8].try_into().context("invalid correlation_id")?);
        let rest = buf[8..].to_vec();
        Ok((
            RequestHeaderV2 {
                api_key,
                api_version,
                correlation_id,
            },
            rest,
        ))
    }
}
