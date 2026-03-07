use anyhow::Result;

use crate::proto::{CompactString, Deserializable, Serializable};

pub struct ResponseHeaderV0 {
    pub correlation_id: i32,
}

impl Serializable for ResponseHeaderV0 {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.correlation_id.serialize(out);
    }
}

#[allow(dead_code)]
pub struct RequestHeaderV2 {
    api_key: i16,
    pub api_version: i16,
    pub correlation_id: i32,
    client_id: CompactString,
}

impl Deserializable for RequestHeaderV2 {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (api_key, buf) = i16::deserialize(buf)?;
        let (api_version, buf) = i16::deserialize(buf)?;
        let (correlation_id, buf) = i32::deserialize(buf)?;
        let (client_id, buf) = CompactString::deserialize(buf)?;
        Ok((
            RequestHeaderV2 {
                api_key,
                api_version,
                correlation_id,
                client_id,
            },
            buf,
        ))
    }
}
