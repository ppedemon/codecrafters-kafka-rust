use crate::proto::{
    CompactArray, CompactString, Deserializable, Serializable, TaggedFields,
    constants::ErrorCode,
    header::{RequestHeaderV2, ResponseHeaderV1},
};
use anyhow::Result;

#[allow(dead_code)]
#[derive(Debug)]
pub struct TopicName {
    topic_name: CompactString,
    tag_buffer: TaggedFields,
}

impl Deserializable for TopicName {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (topic_name, rest) = CompactString::deserialize(buf)?;
        let (tag_buffer, rest) = TaggedFields::deserialize(rest)?;
        Ok((
            TopicName {
                topic_name,
                tag_buffer,
            },
            rest,
        ))
    }
}

#[allow(dead_code)]
pub struct DescribeTopicPartitionsRequest {
    header: RequestHeaderV2,
    topics: CompactArray<TopicName>,
    tag_buffer: TaggedFields,
}

impl Deserializable for DescribeTopicPartitionsRequest {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (header, rest) = RequestHeaderV2::deserialize(buf)?;
        let (topics, rest) = CompactArray::<TopicName>::deserialize(rest)?;
        let (tag_buffer, rest) = TaggedFields::deserialize(rest)?;
        Ok((
            DescribeTopicPartitionsRequest {
                header,
                topics,
                tag_buffer,
            },
            rest,
        ))
    }
}

impl DescribeTopicPartitionsRequest {
    pub async fn exec(&self) -> Result<DescribeTopicPartitionsResponse> {
        let topic_metadata = match &self.topics {
            CompactArray::Null => CompactArray::Null,
            CompactArray::NonNull(topic_names) => {
                let topic_meta = topic_names
                    .iter()
                    .map(|topic_name| TopicMetadata {
                        error_code: ErrorCode::UnknownTopicPartition.as_i16(),
                        topic_name: topic_name.topic_name.clone(),
                        topic_id: uuid::Uuid::from_bytes([0u8; 16]),
                        is_internal: false,
                        partitions: CompactArray::NonNull(vec![]),
                        topic_authorized_partitions: 0,
                        tag_buffer: TaggedFields::default(),
                    })
                    .collect();
                CompactArray::NonNull(topic_meta)
            }
        };
        Ok(DescribeTopicPartitionsResponse {
            header: ResponseHeaderV1 {
                correlation_id: self.header.correlation_id,
                tag_buffer: TaggedFields::default(),
            },
            throttle_time_ms: 0,
            topics: topic_metadata,
            next_cursor: -1,
            tag_buffer: TaggedFields::default(),
        })
    }
}

pub struct PartitionMetadata {}

impl Serializable for PartitionMetadata {
    fn serialize(&self, _: &mut Vec<u8>) {}
}

pub struct TopicMetadata {
    error_code: i16,
    topic_name: CompactString,
    topic_id: uuid::Uuid,
    is_internal: bool,
    partitions: CompactArray<PartitionMetadata>,
    topic_authorized_partitions: i32,
    tag_buffer: TaggedFields,
}

impl Serializable for TopicMetadata {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.error_code.serialize(out);
        self.topic_name.serialize(out);
        self.topic_id.serialize(out);
        self.is_internal.serialize(out);
        self.partitions.serialize(out);
        self.topic_authorized_partitions.serialize(out);
        self.tag_buffer.serialize(out);
    }
}

pub struct DescribeTopicPartitionsResponse {
    header: ResponseHeaderV1,
    throttle_time_ms: i32,
    topics: CompactArray<TopicMetadata>,
    next_cursor: i8,
    tag_buffer: TaggedFields,
}

impl Serializable for DescribeTopicPartitionsResponse {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.header.serialize(out);
        self.throttle_time_ms.serialize(out);
        self.topics.serialize(out);
        self.next_cursor.serialize(out);
        self.tag_buffer.serialize(out);
    }
}
