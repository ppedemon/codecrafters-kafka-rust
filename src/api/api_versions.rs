use anyhow::Result;

use crate::proto::{
    CompactArray, Deserializable, Serializable, TaggedFields,
    constants::{self, ErrorCode},
    header::{RequestHeaderV2, ResponseHeaderV0},
};

struct ApiKey {
    api_key: i16,
    min_version: i16,
    max_version: i16,
    tag_buffer: TaggedFields,
}

impl Serializable for ApiKey {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.api_key.serialize(out);
        self.min_version.serialize(out);
        self.max_version.serialize(out);
        self.tag_buffer.serialize(out);
    }
}

pub struct ApiVersionsResponse {
    header: ResponseHeaderV0,
    error_code: i16,
    api_keys: CompactArray<ApiKey>,
    throttle_time_ms: i32,
    tag_buffer: TaggedFields,
}

impl Serializable for ApiVersionsResponse {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.header.serialize(out);
        self.error_code.serialize(out);
        self.api_keys.serialize(out);
        self.throttle_time_ms.serialize(out);
        self.tag_buffer.serialize(out);
    }
}

pub struct ApiVersionsRequest {
    header: RequestHeaderV2,
}

impl Deserializable for ApiVersionsRequest {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (header, rest) = RequestHeaderV2::deserialize(buf)?;
        Ok((ApiVersionsRequest { header }, rest))
    }
}

impl ApiVersionsRequest {
    pub async fn exec(&self) -> Result<ApiVersionsResponse> {
        let header = ResponseHeaderV0 {
            correlation_id: self.header.correlation_id,
        };
        let error_code = if self.header.api_version <= 4 {
            ErrorCode::Ok
        } else {
            ErrorCode::UnsupportedVersion
        }
        .as_i16();
        Ok(ApiVersionsResponse {
            header,
            error_code,
            api_keys: CompactArray::NonNull(vec![
                ApiKey {
                    api_key: constants::ApiKey::ApiVersions.as_i16(),
                    min_version: 0,
                    max_version: 4,
                    tag_buffer: TaggedFields::default(),
                },
                ApiKey {
                    api_key: constants::ApiKey::DescribeTopicPartitions.as_i16(),
                    min_version: 0,
                    max_version: 0,
                    tag_buffer: TaggedFields::default(),
                },
                ApiKey {
                    api_key: constants::ApiKey::Fetch.as_i16(),
                    min_version: 0,
                    max_version: 16,
                    tag_buffer: TaggedFields::default(),
                },
                ApiKey {
                    api_key: constants::ApiKey::Produce.as_i16(),
                    min_version: 0,
                    max_version: 11,
                    tag_buffer: TaggedFields::default(),
                }
            ]),
            throttle_time_ms: 0,
            tag_buffer: TaggedFields::default(),
        })
    }
}
