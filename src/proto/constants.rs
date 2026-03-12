use num_enum::TryFromPrimitive;

#[repr(i16)]
pub enum ErrorCode {
    Ok = 0,
    UnknownTopicPartition = 3,
    UnsupportedVersion = 35,
    InvalidRequest = 42,
    UnknownTopicId = 100,
}

impl ErrorCode {
    pub fn as_i16(self) -> i16 {
        self as i16
    }
}

#[repr(i16)]
#[derive(TryFromPrimitive)]
pub enum ApiKey {
    Produce = 0,
    Fetch = 1,
    ApiVersions = 18,
    DescribeTopicPartitions = 75,
}

impl ApiKey {
    pub fn as_i16(self) -> i16 {
        self as i16
    }
}
