use anyhow::Result;

use crate::proto::{Deserializable, Serializable, TaggedFields};

pub struct ResponseHeaderV0 {
    pub correlation_id: i32,
}

impl Serializable for ResponseHeaderV0 {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.correlation_id.serialize(out);
    }
}

pub struct ResponseHeaderV1 {
    pub correlation_id: i32,
    pub tag_buffer: TaggedFields,
}

impl Serializable for ResponseHeaderV1 {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.correlation_id.serialize(out);
        self.tag_buffer.serialize(out);
    }
}

impl ResponseHeaderV1 {
    pub fn new(correlation_id: i32) -> Self {
        Self {
            correlation_id,
            tag_buffer: TaggedFields::default(),
        }
    }
}

#[allow(dead_code)]
#[derive(Debug)]
pub struct RequestHeaderV2 {
    api_key: i16,
    pub api_version: i16,
    pub correlation_id: i32,
    client_id: String,
    tagged_fields: TaggedFields,
}

impl Deserializable for RequestHeaderV2 {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (api_key, buf) = i16::deserialize(buf)?;
        let (api_version, buf) = i16::deserialize(buf)?;
        let (correlation_id, buf) = i32::deserialize(buf)?;
        let (client_id, buf) = String::deserialize(buf)?;
        let (tagged_fields, buf) = TaggedFields::deserialize(buf)?;
        Ok((
            RequestHeaderV2 {
                api_key,
                api_version,
                correlation_id,
                client_id,
                tagged_fields,
            },
            buf,
        ))
    }
}
