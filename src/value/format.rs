use crate::codec::{Decoder, Encoder, FRAME_OVERHEAD};
use crate::{validate_key, validate_value, Error, Result, MAX_KEY_BYTES, MAX_VALUE_BYTES};

pub(super) const RECORD_MAGIC: [u8; 4] = *b"WV01";
pub(super) const RECORD_META: usize = 16;
pub(super) const MAX_RECORD_BYTES: usize = MAX_KEY_BYTES + MAX_VALUE_BYTES + RECORD_META;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Reference {
    pub segment: u64,
    pub offset: u64,
    pub size: u32,
    pub checksum: u32,
}

impl Reference {
    pub(crate) fn encode(self, output: &mut Encoder) {
        output.u64(self.segment);
        output.u64(self.offset);
        output.u32(self.size);
        output.u32(self.checksum);
    }

    pub(crate) fn decode(input: &mut Decoder<'_>) -> Result<Self> {
        let reference = Self {
            segment: input.u64()?,
            offset: input.u64()?,
            size: input.u32()?,
            checksum: input.u32()?,
        };
        if reference.segment == 0
            || reference.offset < super::SEGMENT_HEADER_BYTES
            || reference.size as usize > MAX_VALUE_BYTES
        {
            return Err(Error::corrupt("invalid segment reference"));
        }
        Ok(reference)
    }

    pub fn record_bytes(self, key_size: usize) -> u64 {
        FRAME_OVERHEAD + RECORD_META as u64 + key_size as u64 + u64::from(self.size)
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct ValueIdentity {
    pub key: Vec<u8>,
    pub version: u64,
}

impl ValueIdentity {
    pub(crate) fn new(key: Vec<u8>, version: u64) -> Self {
        Self { key, version }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct SegmentRecord {
    pub reference: Reference,
    pub key: Vec<u8>,
    pub version: u64,
}

pub(super) struct Record<'a> {
    pub(super) key: &'a [u8],
    pub(super) version: u64,
    pub(super) bytes: &'a [u8],
}

impl<'a> Record<'a> {
    pub(super) fn encode(self) -> Result<Vec<u8>> {
        validate_key(self.key)?;
        validate_value(self.bytes)?;
        if self.version == 0 {
            return Err(Error::invalid("zero value version"));
        }
        let mut output = Encoder::new(RECORD_META + self.key.len() + self.bytes.len());
        output.u64(self.version);
        output.sized(self.key)?;
        output.sized(self.bytes)?;
        Ok(output.finish())
    }

    pub(super) fn decode(bytes: &'a [u8]) -> Result<Self> {
        let mut input = Decoder::new(bytes, "value record");
        let version = input.u64()?;
        let key = input.sized(MAX_KEY_BYTES)?;
        let bytes = input.sized(MAX_VALUE_BYTES)?;
        input.done()?;
        if key.is_empty() || version == 0 {
            return Err(Error::corrupt("value record has no owner"));
        }
        Ok(Self { key, version, bytes })
    }
}
