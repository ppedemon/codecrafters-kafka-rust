#![allow(dead_code)]

use anyhow::Result;
use std::{io::ErrorKind, path::Path};
use tokio::{
    fs::OpenOptions,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
};

use crate::proto::{Deserializable, Serializable, int::SvInt};

#[derive(Debug)]
pub struct Record {
    length: SvInt,
    attributes: u8,
    timestamp_delta: SvInt,
    offset_delta: SvInt,
    key_length: SvInt,
    key: Vec<u8>,
    value_length: SvInt,
    pub value: Vec<u8>,
    header_array_count: SvInt,
    // Omitting headers for now
}

impl Serializable for Record {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.length.serialize(out);
        self.attributes.serialize(out);
        self.timestamp_delta.serialize(out);
        self.offset_delta.serialize(out);

        self.key_length.serialize(out);
        if self.key.len() > 0 {
            out.extend_from_slice(&self.key);
        }

        self.value_length.serialize(out);
        if self.value.len() > 0 {
            out.extend_from_slice(&self.value);
        }

        self.header_array_count.serialize(out); // Should be zero
    }
}

impl Deserializable for Record {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (length, rest) = SvInt::deserialize(buf)?;
        let (attributes, rest) = u8::deserialize(rest)?;
        let (timestamp_delta, rest) = SvInt::deserialize(rest)?;
        let (offset_delta, rest) = SvInt::deserialize(rest)?;

        let (key_length, rest) = SvInt::deserialize(rest)?;
        let (key, rest) = if key_length.0 == -1 {
            (vec![], rest)
        } else {
            (
                rest[0..key_length.0 as usize].to_vec(),
                &rest[key_length.0 as usize..],
            )
        };

        let (value_length, rest) = SvInt::deserialize(rest)?;
        let (value, rest) = if value_length.0 == -1 {
            (vec![], rest)
        } else {
            (
                rest[0..value_length.0 as usize].to_vec(),
                &rest[value_length.0 as usize..],
            )
        };

        let (header_array_count, rest) = SvInt::deserialize(rest)?;

        Ok((
            Record {
                length,
                attributes,
                timestamp_delta,
                offset_delta,
                key_length,
                key,
                value_length,
                value,
                header_array_count,
            },
            rest,
        ))
    }
}

#[derive(Debug, Clone)]
pub struct RecordBatch {
    base_offset: u64,
    batch_length: u32,
    partition_leader_epoch: u32,
    magic_byte: u8,
    crc: i32,
    attributes: u16,
    pub last_offset_delta: u32,
    base_timestamp: u64,
    max_timestamp: u64,
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    records_length: u32,
    record_bytes: Vec<u8>,
}

impl Serializable for RecordBatch {
    fn serialize(&self, out: &mut Vec<u8>) {
        self.base_offset.serialize(out);
        self.batch_length.serialize(out);
        self.partition_leader_epoch.serialize(out);
        self.magic_byte.serialize(out);
        self.crc.serialize(out);
        self.attributes.serialize(out);
        self.last_offset_delta.serialize(out);
        self.base_timestamp.serialize(out);
        self.max_timestamp.serialize(out);
        self.producer_id.serialize(out);
        self.producer_epoch.serialize(out);
        self.base_sequence.serialize(out);
        self.records_length.serialize(out);
        out.extend_from_slice(&self.record_bytes);
    }
}

pub struct RecordIter<'a> {
    buf: &'a [u8],
}

impl<'a> RecordIter<'a> {
    pub fn new(batch: &'a RecordBatch) -> Self {
        Self {
            buf: &batch.record_bytes,
        }
    }
}

impl<'a> Iterator for RecordIter<'a> {
    type Item = Record;
    fn next(&mut self) -> Option<Self::Item> {
        if self.buf.is_empty() {
            None
        } else {
            match Record::deserialize(&self.buf) {
                Ok((record, rest)) => {
                    self.buf = rest;
                    Some(record)
                }
                Err(_) => {
                    println!("Error deserialing record, aborting iterator");
                    None
                }
            }
        }
    }
}

impl RecordBatch {
    pub fn iter(&self) -> RecordIter<'_> {
        RecordIter::new(self)
    }
}

pub struct LogFile {
    file: tokio::fs::File,
}

impl LogFile {
    pub async fn new_ro(path: impl AsRef<Path>) -> Result<Self> {
        let file = tokio::fs::File::open(path).await?;
        Ok(Self { file })
    }

    pub async fn new_appendable(path: impl AsRef<Path>) -> Result<Self> {
        let file = OpenOptions::new().append(true).open(path).await?;
        Ok(Self { file })
    }

    pub async fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        let base_offset = match self.file.read_u64().await {
            Ok(base_offset) => base_offset,
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e.into()),
        };

        let batch_length = self.file.read_u32().await?;
        let mut buf = vec![0u8; batch_length as usize];
        self.file.read_exact(&mut buf).await?;

        let (partition_leader_epoch, rest) = u32::deserialize(&buf)?;
        let (magic_byte, rest) = u8::deserialize(rest)?;
        let (crc, rest) = i32::deserialize(rest)?;
        let (attributes, rest) = u16::deserialize(rest)?;
        let (last_offset_delta, rest) = u32::deserialize(rest)?;
        let (base_timestamp, rest) = u64::deserialize(rest)?;
        let (max_timestamp, rest) = u64::deserialize(rest)?;
        let (producer_id, rest) = i64::deserialize(rest)?;
        let (producer_epoch, rest) = i16::deserialize(rest)?;
        let (base_sequence, rest) = i32::deserialize(rest)?;
        let (records_length, rest) = u32::deserialize(rest)?;

        Ok(Some(RecordBatch {
            base_offset,
            batch_length,
            partition_leader_epoch,
            magic_byte,
            crc,
            attributes,
            last_offset_delta,
            base_timestamp,
            max_timestamp,
            producer_id,
            producer_epoch,
            base_sequence,
            records_length,
            record_bytes: rest.to_vec(),
        }))
    }

    pub async fn append(&mut self, record_batch_bytes: &[u8]) -> Result<()> {
        self.file.seek(std::io::SeekFrom::End(0)).await?;
        self.file.write_all(record_batch_bytes).await?;
        Ok(())
    }
}
