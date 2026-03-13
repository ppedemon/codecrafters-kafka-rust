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

struct PartitionData {
    index: i32,
    records: CompactArray<u8>,
    tag_buf: TaggedFields,
}

impl Deserializable for PartitionData {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (index, rest) = i32::deserialize(buf)?;
        let (records, rest) = CompactArray::<u8>::deserialize(rest)?;
        let (tag_buf, rest) = TaggedFields::deserialize(rest)?;
        Ok((
            PartitionData {
                index,
                records,
                tag_buf,
            },
            rest,
        ))
    }
}

struct TopicData {
    name: CompactString,
    partition_data: CompactArray<PartitionData>,
    tag_buf: TaggedFields,
}

impl Deserializable for TopicData {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (name, rest) = CompactString::deserialize(buf)?;
        let (partition_data, rest) = CompactArray::<PartitionData>::deserialize(rest)?;
        let (tag_buf, rest) = TaggedFields::deserialize(rest)?;
        Ok((
            TopicData {
                name,
                partition_data,
                tag_buf,
            },
            rest,
        ))
    }
}

pub struct ProduceRequest {
    header: RequestHeaderV2,
    transactional_id: CompactString,
    acks: i16,
    timeout_ms: i32,
    topic_data: CompactArray<TopicData>,
    tag_buf: TaggedFields,
}

impl Deserializable for ProduceRequest {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (header, rest) = RequestHeaderV2::deserialize(buf)?;
        let (transactional_id, rest) = CompactString::deserialize(rest)?;
        let (acks, rest) = i16::deserialize(rest)?;
        let (timeout_ms, rest) = i32::deserialize(rest)?;
        let (topic_data, rest) = CompactArray::<TopicData>::deserialize(rest)?;
        let (tag_buf, rest) = TaggedFields::deserialize(rest)?;
        Ok((
            ProduceRequest {
                header,
                transactional_id,
                acks,
                timeout_ms,
                topic_data,
                tag_buf,
            },
            rest,
        ))
    }
}

struct RecordError {
    batch_index: i32,
    batch_index_error_message: CompactString,
    tag_buf: TaggedFields,
}

impl Serializable for RecordError {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.batch_index.serialize(out);
        self.batch_index_error_message.serialize(out);
        self.tag_buf.serialize(out);
    }
}

struct PartitionResponse {
    index: i32,
    error_code: i16,
    base_offset: i64,
    log_append_time_ms: i64,
    log_start_offset: i64,
    record_errors: CompactArray<RecordError>,
    error_message: CompactString,
    tag_buf: TaggedFields,
}

impl Serializable for PartitionResponse {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.index.serialize(out);
        self.error_code.serialize(out);
        self.base_offset.serialize(out);
        self.log_append_time_ms.serialize(out);
        self.log_start_offset.serialize(out);
        self.record_errors.serialize(out);
        self.error_message.serialize(out);
        self.tag_buf.serialize(out);
    }
}

impl PartitionResponse {
    fn not_found(partition_index: i32) -> Self {
        Self {
            index: partition_index,
            error_code: ErrorCode::UnknownTopicPartition.as_i16(),
            base_offset: -1,
            log_append_time_ms: -1,
            log_start_offset: -1,
            record_errors: CompactArray::empty(),
            error_message: CompactString::from("Unknown topic or partition".to_string()),
            tag_buf: TaggedFields::default(),
        }
    }

    fn ok(partition_index: i32) -> Self {
        Self {
            index: partition_index,
            error_code: ErrorCode::Ok.as_i16(),
            base_offset: 0,
            log_append_time_ms: -1,
            log_start_offset: 0,
            record_errors: CompactArray::empty(),
            error_message: CompactString::Null,
            tag_buf: TaggedFields::default(),
        }
    }
}

struct Response {
    name: CompactString,
    partition_responses: CompactArray<PartitionResponse>,
    tag_buf: TaggedFields,
}

impl Serializable for Response {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.name.serialize(out);
        self.partition_responses.serialize(out);
        self.tag_buf.serialize(out);
    }
}

impl Response {
    fn new(name: String, partition_responses: Vec<PartitionResponse>) -> Self {
        Self {
            name: CompactString::from(name),
            partition_responses: CompactArray::NonNull(partition_responses),
            tag_buf: TaggedFields::default(),
        }
    }
}

pub struct ProduceResponse {
    header: ResponseHeaderV1,
    responses: CompactArray<Response>,
    throttle_time_ms: i32,
    tag_buf: TaggedFields,
}

impl Serializable for ProduceResponse {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.header.serialize(out);
        self.responses.serialize(out);
        self.throttle_time_ms.serialize(out);
        self.tag_buf.serialize(out);
    }
}

impl ProduceResponse {
    fn invalid(correlation_id: i32) -> Self {
        Self {
            header: ResponseHeaderV1::new(correlation_id),
            responses: CompactArray::empty(),
            throttle_time_ms: 0,
            tag_buf: TaggedFields::default(),
        }
    }

    fn new(correlation_id: i32, responses: Vec<Response>) -> Self {
        Self {
            header: ResponseHeaderV1::new(correlation_id),
            responses: CompactArray::NonNull(responses),
            throttle_time_ms: 0,
            tag_buf: TaggedFields::default(),
        }
    }
}

impl ProduceRequest {
    pub async fn exec(&self, broker: &Broker) -> Result<ProduceResponse> {
        let correlation_id = self.header.correlation_id;

        let CompactArray::NonNull(topic_data) = &self.topic_data else {
            return Ok(ProduceResponse::invalid(correlation_id));
        };

        let metadata = Metadata::new(&broker.metadata_log_path).await?;
        let mut responses = Vec::with_capacity(topic_data.len());

        for topic in topic_data {
            let CompactString::NonNull(topic_name) = &topic.name else {
                return Ok(ProduceResponse::invalid(correlation_id));
            };

            let Some(topic_id) = metadata.get_topic_uuid(topic_name) else {
                responses.push(Response::new(
                    topic_name.to_string(),
                    vec![PartitionResponse::not_found(0)],
                ));
                continue;
            };

            let CompactArray::NonNull(partition_data) = &topic.partition_data else {
                responses.push(Response::new(
                    topic_name.to_string(),
                    vec![PartitionResponse::not_found(0)],
                ));
                continue;
            };

            let mut partition_responses = Vec::with_capacity(partition_data.len());
            for partition in partition_data {
                match metadata.get_single_topic_partition(topic_id, partition.index as u32) {
                    None => partition_responses.push(PartitionResponse::not_found(partition.index)),
                    Some(_) => {
                        write_record_batch(broker, topic_name, partition.index, &partition.records)
                            .await?;
                        partition_responses.push(PartitionResponse::ok(partition.index));
                    }
                }
            }
            responses.push(Response::new(topic_name.to_string(), partition_responses));
        }

        Ok(ProduceResponse::new(correlation_id, responses))
    }
}

async fn write_record_batch(
    broker: &Broker,
    topic_name: &str,
    partition_index: i32,
    record_batch_bytes: &CompactArray<u8>,
) -> Result<()> {
    let mut log_file = broker
        .get_appendable_log(topic_name, partition_index)
        .await?;
    match record_batch_bytes {
        CompactArray::Null => anyhow::bail!("null record batch for topic {}", topic_name),
        CompactArray::NonNull(bytes) => log_file.append(bytes).await?,
    }
    Ok(())
}
