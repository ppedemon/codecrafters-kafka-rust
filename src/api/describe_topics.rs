use anyhow::Result;

use crate::broker::Broker;
use crate::metadata::{self, PartitionRecord};
use crate::proto::{
    CompactArray, CompactString, Deserializable, Serializable, TaggedFields,
    constants::ErrorCode,
    header::{RequestHeaderV2, ResponseHeaderV1},
};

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
    pub async fn exec(&self, broker: &Broker) -> Result<DescribeTopicPartitionsResponse> {
        match &self.topics {
            CompactArray::Null => Ok(DescribeTopicPartitionsResponse::empty(
                self.header.correlation_id,
            )),
            CompactArray::NonNull(topics) if topics.is_empty() => Ok(
                DescribeTopicPartitionsResponse::empty(self.header.correlation_id),
            ),
            CompactArray::NonNull(topics) => {
                let metadata = metadata::Metadata::new(&broker.metadata_log_path).await?;
                let mut topic_metadata = Vec::with_capacity(topics.len());
                for topic in topics {
                    match &topic.topic_name {
                        CompactString::Null => topic_metadata.push(TopicMetadata::invalid()),
                        CompactString::NonNull(topic_name) => {
                            if let Some(topic_uuid) = metadata.get_topic_uuid(topic_name) {
                                let partitions: Vec<_> = metadata
                                    .get_topic_partitions(topic_uuid)
                                    .iter()
                                    .map(PartitionMetadata::from)
                                    .collect();
                                topic_metadata
                                    .push(TopicMetadata::new(topic_name, topic_uuid, partitions));
                            } else {
                                topic_metadata.push(TopicMetadata::not_found(topic_name))
                            }
                        }
                    }
                }
                topic_metadata.sort_by(|a, b| {
                    let a_name = a.topic_name.contents().unwrap_or_default();
                    let b_name = b.topic_name.contents().unwrap_or_default();
                    a_name.cmp(b_name)
                });
                Ok(DescribeTopicPartitionsResponse::new(
                    self.header.correlation_id,
                    topic_metadata,
                ))
            }
        }
    }
}

pub struct PartitionMetadata {
    error_code: i16,
    partition_index: i32,
    leader_id: i32,
    leader_epoch: i32,
    replica_nodes: CompactArray<i32>,
    isr_nodes: CompactArray<i32>,
    eligible_leader_replicas: CompactArray<i32>,
    last_known_elr: CompactArray<i32>,
    offline_replicas: CompactArray<i32>,
    tag_buffer: TaggedFields,
}

impl Serializable for PartitionMetadata {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.error_code.serialize(out);
        self.partition_index.serialize(out);
        self.leader_id.serialize(out);
        self.leader_epoch.serialize(out);
        self.replica_nodes.serialize(out);
        self.isr_nodes.serialize(out);
        self.eligible_leader_replicas.serialize(out);
        self.last_known_elr.serialize(out);
        self.offline_replicas.serialize(out);
        self.tag_buffer.serialize(out);
    }
}

impl PartitionMetadata {
    fn from(value: &PartitionRecord) -> Self {
        Self {
            error_code: ErrorCode::Ok.as_i16(),
            partition_index: value.partition_id as i32,
            leader_id: value.leader as i32,
            leader_epoch: value.leader_epoch as i32,
            replica_nodes: value.replicas.clone(),
            isr_nodes: value.in_sync_replicas.clone(),
            eligible_leader_replicas: CompactArray::NonNull(vec![]),
            last_known_elr: CompactArray::NonNull(vec![]),
            offline_replicas: CompactArray::NonNull(vec![]),
            tag_buffer: TaggedFields::default(),
        }
    }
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

impl TopicMetadata {
    pub fn invalid() -> Self {
        Self {
            error_code: ErrorCode::InvalidRequest.as_i16(),
            topic_name: CompactString::Null,
            topic_id: uuid::Uuid::from_bytes([0u8; 16]),
            is_internal: false,
            partitions: CompactArray::NonNull(vec![]),
            topic_authorized_partitions: 0,
            tag_buffer: TaggedFields::default(),
        }
    }

    pub fn not_found(topic_name: &str) -> Self {
        Self {
            error_code: ErrorCode::UnknownTopicPartition.as_i16(),
            topic_name: CompactString::NonNull(topic_name.to_string()),
            topic_id: uuid::Uuid::from_bytes([0u8; 16]),
            is_internal: false,
            partitions: CompactArray::NonNull(vec![]),
            topic_authorized_partitions: 0,
            tag_buffer: TaggedFields::default(),
        }
    }

    pub fn new(
        topic_name: &str,
        topic_id: &uuid::Uuid,
        partitions: Vec<PartitionMetadata>,
    ) -> Self {
        Self {
            error_code: ErrorCode::Ok.as_i16(),
            topic_name: CompactString::NonNull(topic_name.to_string()),
            topic_id: *topic_id,
            is_internal: false,
            partitions: CompactArray::NonNull(partitions),
            topic_authorized_partitions: 0,
            tag_buffer: TaggedFields::default(),
        }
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

impl DescribeTopicPartitionsResponse {
    fn empty(correlation_id: i32) -> Self {
        Self {
            header: ResponseHeaderV1 {
                correlation_id,
                tag_buffer: TaggedFields::default(),
            },
            throttle_time_ms: 0,
            topics: CompactArray::NonNull(vec![]),
            next_cursor: -1,
            tag_buffer: TaggedFields::default(),
        }
    }

    fn new(correlation_id: i32, topic_metadata: Vec<TopicMetadata>) -> Self {
        Self {
            header: ResponseHeaderV1 {
                correlation_id,
                tag_buffer: TaggedFields::default(),
            },
            throttle_time_ms: 0,
            topics: CompactArray::NonNull(topic_metadata),
            next_cursor: -1,
            tag_buffer: TaggedFields::default(),
        }
    }
}
