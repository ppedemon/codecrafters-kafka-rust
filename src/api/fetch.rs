#![allow(dead_code)]

use crate::{
    broker::Broker,
    metadata::Metadata,
    proto::{
        CompactArray, CompactString, Deserializable, Serializable, TaggedFields,
        constants::ErrorCode,
        header::{RequestHeaderV2, ResponseHeaderV1},
    },
};
use anyhow::Result;

#[derive(Debug)]
struct Partition {
    partition: i32,
    current_leader_epoch: i32,
    fetch_offset: i64,
    last_fetched_epoch: i32,
    log_start_offset: i64,
    partition_max_bytes: i32,
}

impl Deserializable for Partition {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (partition, rest) = i32::deserialize(buf)?;
        let (current_leader_epoch, rest) = i32::deserialize(rest)?;
        let (fetch_offset, rest) = i64::deserialize(rest)?;
        let (last_fetched_epoch, rest) = i32::deserialize(rest)?;
        let (log_start_offset, rest) = i64::deserialize(rest)?;
        let (partition_max_bytes, rest) = i32::deserialize(rest)?;
        Ok((
            Partition {
                partition,
                current_leader_epoch,
                fetch_offset,
                last_fetched_epoch,
                log_start_offset,
                partition_max_bytes,
            },
            rest,
        ))
    }
}

#[derive(Debug)]
struct Topic {
    topic_id: uuid::Uuid,
    partitions: CompactArray<Partition>,
}

impl Deserializable for Topic {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (topic_id, rest) = uuid::Uuid::deserialize(buf)?;
        let (partitions, rest) = CompactArray::<Partition>::deserialize(rest)?;
        Ok((
            Topic {
                topic_id,
                partitions,
            },
            rest,
        ))
    }
}

#[derive(Debug)]
struct TopicData {
    topic_id: uuid::Uuid,
    partitions: CompactArray<i32>,
}

impl Deserializable for TopicData {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (topic_id, rest) = uuid::Uuid::deserialize(buf)?;
        let (partitions, rest) = CompactArray::<i32>::deserialize(rest)?;
        Ok((
            TopicData {
                topic_id,
                partitions,
            },
            rest,
        ))
    }
}

#[derive(Debug)]
pub struct FetchRequest {
    header: RequestHeaderV2,
    max_wait_ms: i32,
    min_bytes: i32,
    max_bytes: i32,
    isolation_level: i8,
    session_id: i32,
    session_epoch: i32,
    topics: CompactArray<Topic>,
    forgotten_topics_data: CompactArray<TopicData>,
    rack_id: CompactString,
    tag_buffer: TaggedFields,
}

impl Deserializable for FetchRequest {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (header, rest) = RequestHeaderV2::deserialize(buf)?;
        let (max_wait_ms, rest) = i32::deserialize(rest)?;
        let (min_bytes, rest) = i32::deserialize(rest)?;
        let (max_bytes, rest) = i32::deserialize(rest)?;
        let (isolation_level, rest) = i8::deserialize(rest)?;
        let (session_id, rest) = i32::deserialize(rest)?;
        let (session_epoch, rest) = i32::deserialize(rest)?;
        let (topics, rest) = CompactArray::<Topic>::deserialize(rest)?;
        let (forgotten_topics_data, rest) = CompactArray::<TopicData>::deserialize(rest)?;
        let (rack_id, rest) = CompactString::deserialize(rest)?;
        let (tag_buffer, rest) = TaggedFields::deserialize(rest)?;
        Ok((
            FetchRequest {
                header,
                max_wait_ms,
                min_bytes,
                max_bytes,
                isolation_level,
                session_id,
                session_epoch,
                topics,
                forgotten_topics_data,
                rack_id,
                tag_buffer,
            },
            rest,
        ))
    }
}

struct AbortedTransaction {
    producer_id: i64,
    first_offset: i64,
}

impl Serializable for AbortedTransaction {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.producer_id.serialize(out);
        self.first_offset.serialize(out);
    }
}

struct ResponsePartition {
    partition_index: i32,
    error_code: i16,
    high_watermark: i64,
    last_stable_offset: i64,
    log_start_offset: i64,
    aborted_transactions: CompactArray<AbortedTransaction>,
    preferred_read_replica: i32,
    records: CompactArray<u8>,
    tag_buffer: TaggedFields,
}

impl Serializable for ResponsePartition {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.partition_index.serialize(out);
        self.error_code.serialize(out);
        self.high_watermark.serialize(out);
        self.last_stable_offset.serialize(out);
        self.log_start_offset.serialize(out);
        self.aborted_transactions.serialize(out);
        self.preferred_read_replica.serialize(out);
        self.records.serialize(out);
        self.tag_buffer.serialize(out);
    }
}

impl ResponsePartition {
    pub fn not_found() -> Self {
        Self {
            partition_index: 0,
            error_code: ErrorCode::UnknownTopicId.as_i16(),
            high_watermark: 0,
            last_stable_offset: 0,
            log_start_offset: 0,
            aborted_transactions: CompactArray::NonNull(vec![]),
            preferred_read_replica: 0,
            records: CompactArray::NonNull(vec![]),
            tag_buffer: TaggedFields::default(),
        }
    }

    pub fn empty() -> Self {
        let mut p = Self::not_found();
        p.error_code = ErrorCode::Ok.as_i16();
        p
    }

    pub fn new(partition_index: i32, records: Vec<u8>) -> Self {
        Self {
            partition_index,
            error_code: ErrorCode::Ok.as_i16(),
            high_watermark: 0,
            last_stable_offset: 0,
            log_start_offset: 0,
            aborted_transactions: CompactArray::NonNull(vec![]),
            preferred_read_replica: 0,
            records: CompactArray::NonNull(records),
            tag_buffer: TaggedFields::default(),
        }
    }
}

struct Response {
    topic_id: uuid::Uuid,
    partitions: CompactArray<ResponsePartition>,
    tag_buffer: TaggedFields,
}

impl Serializable for Response {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.topic_id.serialize(out);
        self.partitions.serialize(out);
        self.tag_buffer.serialize(out);
    }
}

impl Response {
    fn not_found(topic_id: &uuid::Uuid) -> Self {
        Self {
            topic_id: *topic_id,
            partitions: CompactArray::NonNull(vec![ResponsePartition::not_found()]),
            tag_buffer: TaggedFields::default(),
        }
    }

    fn empty(topic_id: &uuid::Uuid) -> Self {
        Self {
            topic_id: *topic_id,
            partitions: CompactArray::NonNull(vec![ResponsePartition::empty()]),
            tag_buffer: TaggedFields::default(),
        }
    }

    fn new(topic_id: &uuid::Uuid, partitions: Vec<ResponsePartition>) -> Self {
        Self {
            topic_id: *topic_id,
            partitions: CompactArray::NonNull(partitions),
            tag_buffer: TaggedFields::default(),
        }
    }
}

pub struct FetchResponse {
    header: ResponseHeaderV1,
    throttle_time_ms: i32,
    error_code: i16,
    session_id: i32,
    responses: CompactArray<Response>,
    tag_buffer: TaggedFields,
}

impl Serializable for FetchResponse {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.header.serialize(out);
        self.throttle_time_ms.serialize(out);
        self.error_code.serialize(out);
        self.session_id.serialize(out);
        self.responses.serialize(out);
        self.tag_buffer.serialize(out);
    }
}

impl FetchResponse {
    pub fn invalid(correlation_id: i32) -> Self {
        Self {
            header: ResponseHeaderV1::new(correlation_id),
            throttle_time_ms: 0,
            error_code: ErrorCode::InvalidRequest.as_i16(),
            session_id: 0,
            responses: CompactArray::NonNull(vec![]),
            tag_buffer: TaggedFields::default(),
        }
    }
}

impl FetchRequest {
    pub async fn exec(&self, broker: &Broker) -> Result<FetchResponse> {
        let CompactArray::NonNull(topics) = &self.topics else {
            return Ok(FetchResponse::invalid(self.header.correlation_id));
        };

        let header = ResponseHeaderV1 {
            correlation_id: self.header.correlation_id,
            tag_buffer: TaggedFields::default(),
        };

        if topics.is_empty() {
            return Ok(FetchResponse {
                header,
                throttle_time_ms: 0,
                error_code: ErrorCode::Ok.as_i16(),
                session_id: 0,
                responses: CompactArray::NonNull(vec![]),
                tag_buffer: TaggedFields::default(),
            });
        }

        let metadata = Metadata::new(&broker.metadata_log_path).await?;

        println!("Request data: {:?}", self);

        let mut responses = Vec::with_capacity(topics.len());
        for topic in topics {
            match metadata.get_topic_name(&topic.topic_id) {
                None => responses.push(Response::not_found(&topic.topic_id)),
                Some(topic_name) => {
                    responses.push(Self::process_topic(broker, topic_name, topic).await?)
                }
            }
        }

        Ok(FetchResponse {
            header,
            throttle_time_ms: 0,
            error_code: ErrorCode::Ok.as_i16(),
            session_id: 0,
            responses: CompactArray::NonNull(responses),
            tag_buffer: TaggedFields::default(),
        })
    }

    async fn process_topic(broker: &Broker, topic_name: &str, topic: &Topic) -> Result<Response> {
        match &topic.partitions {
            CompactArray::Null => Ok(Response::empty(&topic.topic_id)),
            CompactArray::NonNull(partitions) => {
                let mut partition_result = Vec::with_capacity(partitions.len());
                for p in partitions {
                    partition_result.push(Self::process_partition(broker, topic_name, &p).await?);
                }
                Ok(Response::new(&topic.topic_id, partition_result))
            }
        }
    }

    async fn process_partition(
        broker: &Broker,
        topic_name: &str,
        partition: &Partition,
    ) -> Result<ResponsePartition> {
        let mut log = broker.get_log(topic_name, partition.partition).await?;
        let mut bytes = Vec::with_capacity(1024);
        while let Some(record_batch) = log.next_batch().await? {
            record_batch.serialize(&mut bytes);
        }
        Ok(ResponsePartition::new(partition.partition, bytes))
    }
}
