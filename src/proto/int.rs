use crate::proto::{Deserializable, Serializable};
use anyhow::Result;

impl Serializable for i8 {
    fn serialize(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_be_bytes());
    }
}

impl Deserializable for i8 {
    fn deserialize(buf: &[u8]) -> anyhow::Result<(Self, &[u8])> {
        if buf.len() < 1 {
            anyhow::bail!("unable to extract i8");
        }
        Ok((buf[0] as i8, &buf[1..]))
    }
}

impl Serializable for i16 {
    fn serialize(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_be_bytes());
    }
}

impl Deserializable for i16 {
    fn deserialize(buf: &[u8]) -> anyhow::Result<(Self, &[u8])> {
        if buf.len() < 2 {
            anyhow::bail!("unable to extract i16");
        }
        let slice: [u8; 2] = buf[0..2].try_into()?;
        Ok((i16::from_be_bytes(slice), &buf[2..]))
    }
}

impl Serializable for i32 {
    fn serialize(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_be_bytes());
    }
}

impl Deserializable for i32 {
    fn deserialize(buf: &[u8]) -> anyhow::Result<(Self, &[u8])> {
        if buf.len() < 4 {
            anyhow::bail!("unable to extract i32");
        }
        let slice: [u8; 4] = buf[0..4].try_into()?;
        Ok((i32::from_be_bytes(slice), &buf[4..]))
    }
}

impl Serializable for i64 {
    fn serialize(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_be_bytes());
    }
}

impl Deserializable for i64 {
    fn deserialize(buf: &[u8]) -> anyhow::Result<(Self, &[u8])> {
        if buf.len() < 8 {
            anyhow::bail!("unable to extract i64");
        }
        let slice: [u8; 8] = buf[0..8].try_into()?;
        Ok((i64::from_be_bytes(slice), &buf[8..]))
    }
}

impl Serializable for u32 {
    fn serialize(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_be_bytes());
    }
}

impl Deserializable for u32 {
    fn deserialize(buf: &[u8]) -> anyhow::Result<(Self, &[u8])> {
        if buf.len() < 4 {
            anyhow::bail!("unable to extract u32");
        }
        let slice: [u8; 4] = buf[0..4].try_into()?;
        Ok((u32::from_be_bytes(slice), &buf[4..]))
    }
}

impl Serializable for u64 {
    fn serialize(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_be_bytes());
    }
}

impl Deserializable for u64 {
    fn deserialize(buf: &[u8]) -> anyhow::Result<(Self, &[u8])> {
        if buf.len() < 8 {
            anyhow::bail!("unable to extract u64");
        }
        let slice: [u8; 8] = buf[0..8].try_into()?;
        Ok((u64::from_be_bytes(slice), &buf[8..]))
    }
}

pub struct UvInt(pub u64);

impl Serializable for UvInt {
    fn serialize(&self, out: &mut Vec<u8>) {
        let mut n = self.0;
        loop {
            let byte = (n & 0x7f) as u8;
            n >>= 7;
            if n == 0 {
                out.push(byte);
                break;
            }
            out.push(byte | 0x80);
        }
    }
}

impl Deserializable for UvInt {
    fn deserialize(buf: &[u8]) -> Result<(Self, &[u8])> {
        let mut result = 0u64;
        for (i, n) in buf.iter().enumerate() {
            if i == 10 {
                anyhow::bail!("invalid unsigned varint");
            }

            result |= ((n & 0x7f) as u64) << (7 * i);
            if n & 0x80 == 0 {
                return Ok((UvInt(result), &buf[i + 1..]));
            }
        }
        anyhow::bail!("invalid unsigned varint")
    }
}

#[cfg(test)]
mod tests {
    use super::{Deserializable, Serializable, UvInt};

    #[test]
    fn encode_single_byte() {
        let mut buf = Vec::with_capacity(10);
        UvInt(1u64).serialize(&mut buf);
        assert_eq!(buf, vec![1]);
    }

    #[test]
    fn encode_two_bytes() {
        let mut buf = Vec::with_capacity(10);
        UvInt(300).serialize(&mut buf);
        assert_eq!(buf, vec![0xAC, 2]);
    }

    #[test]
    fn decode_single_byte() {
        let buf = [0x05];
        let (v, rest) = UvInt::deserialize(&buf).unwrap();
        assert_eq!(v.0, 5);
        assert_eq!(rest.len(), 0);
    }

    #[test]
    fn decode_two_bytes() {
        let buf = [0xAC, 0x02]; // 300
        let (v, rest) = UvInt::deserialize(&buf).unwrap();
        assert_eq!(v.0, 300);
        assert_eq!(rest.len(), 0);
    }

    #[test]
    fn decode_with_remaining_bytes() {
        let buf = [0x01, 0xFF, 0xFF];
        let (v, rest) = UvInt::deserialize(&buf).unwrap();
        assert_eq!(v.0, 1);
        assert_eq!(rest, &[0xFF, 0xFF]);
    }

    #[test]
    fn encode_decode() {
        let n = 34289462u64;
        let mut buf = Vec::with_capacity(10);
        UvInt(n).serialize(&mut buf);
        let (v, rest) = UvInt::deserialize(&buf).unwrap();
        assert_eq!(v.0, n);
        assert_eq!(rest.len(), 0);
    }
}
