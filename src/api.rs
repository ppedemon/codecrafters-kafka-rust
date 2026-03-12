use anyhow::{Context, Result};

use crate::{
    api::{
        api_versions::{ApiVersionsRequest, ApiVersionsResponse},
        describe_topics::{DescribeTopicPartitionsRequest, DescribeTopicPartitionsResponse},
        fetch::{FetchRequest, FetchResponse},
        produce::{ProduceRequest, ProduceResponse},
    },
    broker::Broker,
    proto::{Deserializable, Serializable, constants::ApiKey},
};

mod api_versions;
mod describe_topics;
mod fetch;
mod produce;

pub enum Request {
    ApiVersions(ApiVersionsRequest),
    DescribeTopicPartitions(DescribeTopicPartitionsRequest),
    Fetch(FetchRequest),
    Produce(ProduceRequest),
}

pub enum Response {
    ApiVersions(ApiVersionsResponse),
    DescribeTopicPartitions(DescribeTopicPartitionsResponse),
    Fetch(FetchResponse),
    Produce(ProduceResponse),
}

impl Request {
    pub fn read(api_key: i16, buf: &[u8]) -> Result<Self> {
        match ApiKey::try_from(api_key).with_context(|| format!("invalid api_key: {}", api_key))? {
            ApiKey::ApiVersions => {
                let (req, _) = api_versions::ApiVersionsRequest::deserialize(buf)?;
                Ok(Self::ApiVersions(req))
            }
            ApiKey::DescribeTopicPartitions => {
                let (req, _) = describe_topics::DescribeTopicPartitionsRequest::deserialize(buf)?;
                Ok(Self::DescribeTopicPartitions(req))
            }
            ApiKey::Fetch => {
                let (req, _) = fetch::FetchRequest::deserialize(buf)?;
                Ok(Self::Fetch(req))
            }
            ApiKey::Produce => {
                let (req, _) = produce::ProduceRequest::deserialize(buf)?;
                Ok(Self::Produce(req))
            }
        }
    }

    pub async fn exec(&self, broker: &Broker) -> Result<Response> {
        match self {
            Request::ApiVersions(req) => Ok(Response::ApiVersions(req.exec().await?)),
            Request::DescribeTopicPartitions(req) => {
                Ok(Response::DescribeTopicPartitions(req.exec(broker).await?))
            }
            Request::Fetch(req) => Ok(Response::Fetch(req.exec(broker).await?)),
            Request::Produce(req) => Ok(Response::Produce(req.exec(broker).await?)),
        }
    }
}

impl Response {
    pub fn serialize(&self, out: &mut Vec<u8>) {
        match self {
            Response::ApiVersions(r) => r.serialize(out),
            Response::DescribeTopicPartitions(r) => r.serialize(out),
            Response::Fetch(r) => r.serialize(out),
            Response::Produce(r) => r.serialize(out),
        }
    }
}
