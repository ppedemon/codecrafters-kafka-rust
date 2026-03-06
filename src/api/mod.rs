#![allow(dead_code, unused_imports)]

use crate::header::RequestHeaderV2;
use anyhow::Result;

mod api_versions;

pub trait ApiRequest: Sized {
    type Response;
    fn parse(header: RequestHeaderV2, buf: &[u8]) -> Result<Self>;
    async fn exec(&self) -> Result<Self::Response>;
}

pub trait ApiResponse {
    fn serialize(&self) -> Vec<u8>;
}

async fn handle<R>(header: RequestHeaderV2, buf: &[u8]) -> Result<Vec<u8>>
where
    R: ApiRequest,
    R::Response: ApiResponse,
{
    let request = R::parse(header, buf)?;
    let response = request.exec().await?;
    Ok(response.serialize())
}

pub async fn dispatch(header: RequestHeaderV2, buf: &[u8]) -> Result<Vec<u8>> {
    match header.api_key {
        18 => handle::<api_versions::Request>(header, buf).await,
        other => anyhow::bail!("Invalid api_key: {}", other),
    }
}
