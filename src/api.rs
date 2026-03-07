use anyhow::{Context, Result, anyhow};

use crate::{
    api::api_versions::{ApiVersionsRequest, ApiVersionsResponse},
    proto::{Deserializable, Serializable, constants::ApiKey},
};

mod api_versions;

pub enum Request {
    ApiVersions(ApiVersionsRequest),
}

pub enum Response {
    ApiVersions(ApiVersionsResponse),
}

impl Request {
    pub async fn exec(&self) -> Result<Response> {
        match self {
            Request::ApiVersions(req) => req.exec().await.map(Response::ApiVersions),
        }
    }
}

impl Response {
    pub fn serialize(&self, out: &mut Vec<u8>) {
        match self {
            Response::ApiVersions(resp) => resp.serialize(out),
        }
    }
}

pub fn read_request(api_key: i16, buf: &[u8]) -> Result<Request> {
    match ApiKey::try_from(api_key).with_context(|| format!("invalid api_key: {}", api_key))? {
        ApiKey::ApiVersions => {
            let (req, _) = api_versions::ApiVersionsRequest::deserialize(buf)?;
            Ok(Request::ApiVersions(req))
        }
        _ => Err(anyhow!("unsupported api key: {}", api_key)),
    }
}
