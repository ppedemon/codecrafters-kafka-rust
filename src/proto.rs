use anyhow::Result;

use crate::proto::int::UvInt;

pub mod constants;
pub mod header;
pub mod int;

pub trait Serializable {
    fn serialize(&self, out: &mut Vec<u8>);
}

pub trait Deserializable: Sized {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])>;
}

pub enum CompactArray<T> {
    Null,
    NonNull(Vec<T>),
}

impl<T: Serializable> Serializable for CompactArray<T> {
    fn serialize(&self, out: &mut Vec<u8>) {
        match self {
            CompactArray::Null => UvInt(0).serialize(out),
            CompactArray::NonNull(elems) => {
                UvInt((elems.len() + 1) as u64).serialize(out);
                for elem in elems {
                    elem.serialize(out);
                }
            }
        }
    }
}

impl<T: Deserializable> Deserializable for CompactArray<T> {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (len, rest) = UvInt::deserialize(buf)?;
        if len.0 == 0 {
            Ok((CompactArray::Null, rest))
        } else {
            let len = len.0 as usize - 1;
            let mut result = Vec::with_capacity(len);
            let mut slice = rest;
            for _ in 0..len {
                let (elem, rest) = T::deserialize(slice)?;
                result.push(elem);
                slice = rest;
            }
            Ok((CompactArray::NonNull(result), slice))
        }
    }
}

pub enum CompactString {
    Null,
    NonNull(String),
}

impl Serializable for CompactString {
    fn serialize(&self, out: &mut Vec<u8>) {
        match self {
            CompactString::Null => UvInt(0).serialize(out),
            CompactString::NonNull(s) => {
                UvInt((s.len() + 1) as u64).serialize(out);
                out.extend_from_slice(s.as_bytes());
            }
        }
    }
}

impl Deserializable for CompactString {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (len, rest) = UvInt::deserialize(buf)?;
        if len.0 == 0 {
            Ok((CompactString::Null, rest))
        } else {
            let len = len.0 as usize - 1;
            let s = String::from_utf8(rest[0..len].to_vec())?;
            Ok((CompactString::NonNull(s), &rest[len..]))
        }
    }
}

pub struct TaggedFields {
    fields: Vec<(usize, Vec<u8>)>,
}

impl Default for TaggedFields {
    fn default() -> Self {
        TaggedFields { fields: vec![] }
    }
}

impl Serializable for TaggedFields {
    fn serialize(&self, out: &mut Vec<u8>) {
        UvInt(self.fields.len() as u64).serialize(out);
        for (tag, elem) in &self.fields {
            UvInt(*tag as u64).serialize(out);
            UvInt(elem.len() as u64).serialize(out);
            out.extend_from_slice(elem);
        }
    }
}

impl Deserializable for TaggedFields {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let (len, rest) = UvInt::deserialize(buf)?;
        let mut fields = Vec::with_capacity(len.0 as usize);
        let mut slice = rest;
        for _ in 0..len.0 {
            let (tag, rest) = UvInt::deserialize(slice)?;
            let (len, rest) = UvInt::deserialize(rest)?;
            fields.push((tag.0 as usize, rest[0..len.0 as usize].to_vec()));
            slice = &rest[len.0 as usize..];
        }
        Ok((TaggedFields { fields }, slice))
    }
}
