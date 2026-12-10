use crate::codec::{Decoder, Encoder, FRAME_OVERHEAD};
use crate::{validate_key, validate_value, Error, Result, MAX_KEY_BYTES, MAX_VALUE_BYTES};

pub(super) const RECORD_MAGIC: [u8; 4] = *b"WV01";
pub(super) const PACKED_RECORD_MAGIC: [u8; 4] = *b"WV02";
pub(super) const RECORD_META: usize = 16;
pub(super) const MAX_RECORD_BYTES: usize = MAX_KEY_BYTES + MAX_VALUE_BYTES + RECORD_META;

const PACKED_BIT: u32 = 1 << 31;

/// A physical value frame owned by one key and logical version.
///
/// The 24-byte index and journal layout is unchanged from the original
/// format, so rows and journal frames written before value compression remain
/// readable. Bit 31 of `size` marks a compressed frame; the low 31 bits always
/// hold the decoded value length. A compressed frame's stored payload length
/// is recovered from the frame header when the segment is read or scanned.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Reference {
    pub segment: u64,
    pub offset: u64,
    pub size: u32,
    pub checksum: u32,
}

impl Reference {
    pub(crate) fn new(segment: u64, offset: u64, payload_len: u32, checksum: u32, packed: bool) -> Self {
        Self {
            segment,
            offset,
            size: if packed { payload_len | PACKED_BIT } else { payload_len },
            checksum,
        }
    }

    pub fn packed(self) -> bool {
        self.size & PACKED_BIT != 0
    }

    /// Decoded value length, without the compression marker bit.
    pub fn payload_len(self) -> u32 {
        self.size & !PACKED_BIT
    }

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
            || reference.payload_len() as usize > MAX_VALUE_BYTES
        {
            return Err(Error::corrupt("invalid segment reference"));
        }
        Ok(reference)
    }

    /// Physical frame footprint, given the payload length stored in the frame.
    pub fn record_bytes(self, key_size: usize, stored_len: u32) -> u64 {
        FRAME_OVERHEAD + RECORD_META as u64 + key_size as u64 + u64::from(stored_len)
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

/// A value paired with the exact payload bytes stored for it.
pub(super) struct StoredValue {
    pub(super) bytes: Vec<u8>,
    pub(super) encoded: Vec<u8>,
    pub(super) packed: bool,
}

impl StoredValue {
    /// Literal payload, as used for fresh commits.
    pub(crate) fn literal(bytes: Vec<u8>) -> Self {
        Self { encoded: bytes.clone(), bytes, packed: false }
    }

    /// Compress bytes when the packed record is smaller, as used when cold
    /// values are relocated during cleaning.
    pub(crate) fn compressed(bytes: Vec<u8>) -> Self {
        match super::compress::compress(&bytes) {
            Some(encoded) if encoded.len() < bytes.len() => Self { bytes, encoded, packed: true },
            _ => Self::literal(bytes),
        }
    }

    pub(crate) fn payload_len(&self) -> u32 {
        self.bytes.len() as u32
    }

    pub(crate) fn encoded_len(&self) -> u32 {
        self.encoded.len() as u32
    }
}

/// A decoded value frame. The payload remains in its stored form so callers
/// can validate identity before paying for decompression.
pub(super) struct Record<'a> {
    pub(super) key: &'a [u8],
    pub(super) version: u64,
    pub(super) packed: bool,
    pub(super) logical: usize,
    pub(super) stored: &'a [u8],
}

impl<'a> Record<'a> {
    pub(super) fn encode(key: &[u8], version: u64, value: &StoredValue) -> Result<Vec<u8>> {
        validate_key(key)?;
        validate_value(&value.bytes)?;
        if version == 0 {
            return Err(Error::invalid("zero value version"));
        }
        let mut output = Encoder::new(RECORD_META + key.len() + value.encoded.len());
        output.u64(version);
        output.sized(key)?;
        if value.packed {
            output.u32(value.bytes.len() as u32);
            output.raw(&value.encoded);
        } else {
            output.sized(&value.encoded)?;
        }
        Ok(output.finish())
    }

    pub(super) fn decode(bytes: &'a [u8], packed: bool) -> Result<Self> {
        let mut input = Decoder::new(bytes, "value record");
        let version = input.u64()?;
        let key = input.sized(MAX_KEY_BYTES)?;
        let (logical, stored) = if packed {
            let logical = input.u32()? as usize;
            if logical > MAX_VALUE_BYTES {
                return Err(Error::corrupt("compressed value exceeds 8 MiB"));
            }
            (logical, input.rest())
        } else {
            let stored = input.sized(MAX_VALUE_BYTES)?;
            (stored.len(), stored)
        };
        input.done()?;
        if key.is_empty() || version == 0 {
            return Err(Error::corrupt("value record has no owner"));
        }
        Ok(Self { key, version, packed, logical, stored })
    }

    pub(super) fn bytes(&self) -> Result<Vec<u8>> {
        if self.packed {
            super::compress::decompress(self.stored, self.logical)
        } else {
            Ok(self.stored.to_vec())
        }
    }
}
