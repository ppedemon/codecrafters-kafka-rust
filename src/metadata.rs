#![allow(dead_code)]

use anyhow::{Context, Result};
use num_enum::TryFromPrimitive;
use std::collections::BTreeMap;
use std::path::Path;

use crate::{
    logfile::LogFile,
    proto::{CompactArray, CompactString, Deserializable, TaggedFields},
};

struct RecordHeader {
    frame_version: u8,
    record_type: u8,
    record_version: u8,
}

impl Deserializable for RecordHeader {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (frame_version, rest) = u8::deserialize(buf)?;
        let (record_type, rest) = u8::deserialize(rest)?;
        let (record_version, rest) = u8::deserialize(rest)?;
        Ok((
            RecordHeader {
                frame_version,
                record_type,
                record_version,
            },
            rest,
        ))
    }
}

struct FeatureRecord {
    name: CompactString,
    feature_level: u16,
    tagged_fields: TaggedFields,
}

impl Deserializable for FeatureRecord {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (name, rest) = CompactString::deserialize(buf)?;
        let (feature_level, rest) = u16::deserialize(rest)?;
        let (tagged_fields, rest) = TaggedFields::deserialize(rest)?;
        Ok((
            FeatureRecord {
                name,
                feature_level,
                tagged_fields,
            },
            rest,
        ))
    }
}

struct TopicRecord {
    topic_name: CompactString,
    topic_uuid: uuid::Uuid,
    tagged_fields: TaggedFields,
}

impl Deserializable for TopicRecord {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (topic_name, rest) = CompactString::deserialize(buf)?;
        let (topic_uuid, rest) = uuid::Uuid::deserialize(rest)?;
        let (tagged_fields, rest) = TaggedFields::deserialize(rest)?;
        Ok((
            TopicRecord {
                topic_name,
                topic_uuid,
                tagged_fields,
            },
            rest,
        ))
    }
}

#[derive(Debug)]
pub struct PartitionRecord {
    pub partition_id: u32,
    pub topic_uuid: uuid::Uuid,
    pub replicas: CompactArray<i32>,
    pub in_sync_replicas: CompactArray<i32>,
    pub removing_replicas: CompactArray<i32>,
    pub adding_replicas: CompactArray<i32>,
    pub leader: u32,
    pub leader_epoch: u32,
    pub partition_epoch: u32,
    pub directories: CompactArray<uuid::Uuid>,
    tagged_fields: TaggedFields,
}

impl Deserializable for PartitionRecord {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (partition_id, rest) = u32::deserialize(buf)?;
        let (topic_uuid, rest) = uuid::Uuid::deserialize(rest)?;
        let (replicas, rest) = CompactArray::<i32>::deserialize(rest)?;
        let (in_sync_replicas, rest) = CompactArray::<i32>::deserialize(rest)?;
        let (removing_replicas, rest) = CompactArray::<i32>::deserialize(rest)?;
        let (adding_replicas, rest) = CompactArray::<i32>::deserialize(rest)?;
        let (leader, rest) = u32::deserialize(rest)?;
        let (leader_epoch, rest) = u32::deserialize(rest)?;
        let (partition_epoch, rest) = u32::deserialize(rest)?;
        let (directories, rest) = CompactArray::<uuid::Uuid>::deserialize(rest)?;
        let (tagged_fields, rest) = TaggedFields::deserialize(rest)?;
        Ok((
            PartitionRecord {
                partition_id,
                topic_uuid,
                replicas,
                in_sync_replicas,
                removing_replicas,
                adding_replicas,
                leader,
                leader_epoch,
                partition_epoch,
                directories,
                tagged_fields,
            },
            rest,
        ))
    }
}

#[repr(u8)]
#[derive(TryFromPrimitive)]
enum RecordType {
    FeatureRecord = 12,
    TopicRecord = 2,
    PartitionRecord = 3,
}

#[derive(Debug)]
pub struct Metadata {
    features: BTreeMap<String, u16>,
    topics: BTreeMap<String, uuid::Uuid>,
    uuids: BTreeMap<uuid::Uuid, String>,
    partitions: BTreeMap<uuid::Uuid, Vec<PartitionRecord>>,
}

impl Metadata {
    pub async fn new(path: impl AsRef<Path>) -> Result<Self> {
        let mut features = BTreeMap::<String, u16>::new();
        let mut topics = BTreeMap::<String, uuid::Uuid>::new();
        let mut uuids = BTreeMap::<uuid::Uuid, String>::new();
        let mut partitions = BTreeMap::<uuid::Uuid, Vec<PartitionRecord>>::new();

        let mut log_file = LogFile::new_ro(path).await?;
        while let Some(record_batch) = log_file.next_batch().await? {
            for record in record_batch.iter() {
                let (header, rest) = RecordHeader::deserialize(&record.value)?;
                let record_type = header.record_type;
                match RecordType::try_from(record_type)
                    .with_context(|| format!("invalid record type: {}", record_type))?
                {
                    RecordType::FeatureRecord => {
                        let (record, _) = FeatureRecord::deserialize(rest)?;
                        match record.name {
                            CompactString::Null => {}
                            CompactString::NonNull(name) => {
                                features.insert(name, record.feature_level);
                            }
                        }
                    }
                    RecordType::TopicRecord => {
                        let (record, _) = TopicRecord::deserialize(rest)?;
                        match record.topic_name {
                            CompactString::Null => {
                                anyhow::bail!("Found null topic name in metadata")
                            }
                            CompactString::NonNull(name) => {
                                topics.insert(name.clone(), record.topic_uuid);
                                uuids.insert(record.topic_uuid, name.clone());
                            }
                        }
                    }
                    RecordType::PartitionRecord => {
                        let (record, _) = PartitionRecord::deserialize(rest)?;
                        partitions
                            .entry(record.topic_uuid)
                            .or_default()
                            .push(record);
                    }
                }
            }
        }
        Ok(Metadata {
            features,
            topics,
            uuids,
            partitions,
        })
    }

    pub fn get_topic_uuid(&self, name: &str) -> Option<&uuid::Uuid> {
        self.topics.get(name)
    }

    pub fn get_topic_name(&self, topic_id: &uuid::Uuid) -> Option<&String> {
        self.uuids.get(topic_id)
    }

    pub fn get_topic_partitions(&self, topic_id: &uuid::Uuid) -> &[PartitionRecord] {
        self.partitions
            .get(topic_id)
            .map(|v| &**v)
            .unwrap_or_default()
    }

    pub fn get_single_topic_partition(
        &self,
        topic_id: &uuid::Uuid,
        partition_id: u32,
    ) -> Option<&PartitionRecord> {
        let all_partitions = self.get_topic_partitions(topic_id);
        all_partitions
            .iter()
            .find(|p| p.partition_id == partition_id)
    }
}
