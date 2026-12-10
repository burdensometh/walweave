//! A small, dependency-free LZ codec used for relocated value payloads.
//!
//! The stream is a sequence of byte-oriented commands. A token below `0x80`
//! introduces a literal run of `token + 1` bytes. A token at or above `0x80`
//! introduces a back reference: the low six bits select a length of
//! `3..=66` bytes, and the following three bytes hold the zero-based
//! distance. Distances and lengths are bounded by the value size limit, and
//! the decoder verifies the exact decoded length before returning.

const MIN_MATCH: usize = 3;
const MAX_MATCH: usize = 66;
const MAX_LITERAL: usize = 128;
const WINDOW: usize = 1 << 24;
const HASH_BITS: usize = 16;
const HASH_SIZE: usize = 1 << HASH_BITS;
const MAX_CHAIN: usize = 64;
const TOKEN_EXTRA: usize = 5;

fn hash(data: &[u8], position: usize) -> usize {
    let key = u32::from_le_bytes([
        data[position],
        data[position + 1],
        data[position + 2],
        0,
    ]);
    ((key.wrapping_mul(0x9e37_79b1) >> (32 - HASH_BITS)) as usize) & (HASH_SIZE - 1)
}

fn literal(output: &mut Vec<u8>, run: &[u8]) {
    let mut position = 0;
    while position < run.len() {
        let count = (run.len() - position).min(MAX_LITERAL);
        output.push((count - 1) as u8);
        output.extend_from_slice(&run[position..position + count]);
        position += count;
    }
}

/// Returns the compressed form when it is smaller than the source plus the
/// fixed framing cost of the compressed record kind.
pub(super) fn compress(input: &[u8]) -> Option<Vec<u8>> {
    if input.len() < MIN_MATCH + TOKEN_EXTRA {
        return None;
    }
    let mut head = vec![-1i32; HASH_SIZE];
    let mut chain = vec![-1i32; input.len()];
    let mut output = Vec::with_capacity(input.len() / 2);
    let mut pending = Vec::with_capacity(MAX_LITERAL);
    let mut position = 0;
    while position < input.len() {
        let remaining = input.len() - position;
        let mut best = 0usize;
        let mut best_position = 0usize;
        if remaining >= MIN_MATCH {
            let slot = hash(input, position);
            let mut candidate = head[slot];
            let mut attempts = 0;
            while candidate >= 0 && attempts < MAX_CHAIN {
                let distance = position - candidate as usize;
                if distance > WINDOW {
                    break;
                }
                let limit = remaining.min(MAX_MATCH);
                let mut length = 0;
                while length < limit
                    && input[candidate as usize + length] == input[position + length]
                {
                    length += 1;
                }
                if length > best {
                    best = length;
                    best_position = candidate as usize;
                    if length == limit {
                        break;
                    }
                }
                candidate = chain[candidate as usize];
                attempts += 1;
            }
            chain[position] = head[slot];
            head[slot] = position as i32;
        }
        if best >= MIN_MATCH {
            literal(&mut output, &pending);
            pending.clear();
            let distance = position - best_position;
            output.push(0x80 | ((best - MIN_MATCH) as u8 & 0x3f));
            let encoded = (distance - 1) as u32;
            output.extend_from_slice(&encoded.to_le_bytes()[..3]);
            for offset in 1..best {
                let next = position + offset;
                if next + 2 < input.len() {
                    let slot = hash(input, next);
                    chain[next] = head[slot];
                    head[slot] = next as i32;
                }
            }
            position += best;
        } else {
            pending.push(input[position]);
            if pending.len() == MAX_LITERAL {
                literal(&mut output, &pending);
                pending.clear();
            }
            position += 1;
        }
    }
    literal(&mut output, &pending);
    if output.len() + TOKEN_EXTRA < input.len() {
        Some(output)
    } else {
        None
    }
}

pub(super) fn decompress(input: &[u8], expected: usize) -> crate::Result<Vec<u8>> {
    let mut output = Vec::with_capacity(expected);
    let mut position = 0;
    while position < input.len() {
        let token = input[position];
        position += 1;
        if token < 0x80 {
            let count = token as usize + 1;
            if count > input.len() - position {
                return Err(crate::Error::corrupt("compressed literal run is truncated"));
            }
            output.extend_from_slice(&input[position..position + count]);
            position += count;
        } else {
            let length = (token as usize & 0x3f) + MIN_MATCH;
            if input.len() - position < 3 {
                return Err(crate::Error::corrupt("compressed distance is truncated"));
            }
            let distance = u32::from_le_bytes([
                input[position],
                input[position + 1],
                input[position + 2],
                0,
            ]) as usize
                + 1;
            position += 3;
            if distance > output.len() {
                return Err(crate::Error::corrupt("compressed distance precedes output"));
            }
            for _ in 0..length {
                let byte = output[output.len() - distance];
                output.push(byte);
            }
        }
        if output.len() > expected {
            return Err(crate::Error::corrupt("compressed value exceeds declared length"));
        }
    }
    if output.len() != expected {
        return Err(crate::Error::corrupt("compressed value has the wrong length"));
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::{compress, decompress};

    #[test]
    fn round_trips_repetitive_and_binary_inputs() {
        let samples = [
            b"abcabcabcabcabcabcabcabc".to_vec(),
            vec![0u8; 5000],
            (0..4096u32).map(|value| (value % 7) as u8).collect(),
            b"the quick brown fox jumps over the lazy dog".to_vec(),
        ];
        for sample in samples {
            if let Some(encoded) = compress(&sample) {
                assert!(encoded.len() < sample.len());
                assert_eq!(decompress(&encoded, sample.len()).unwrap(), sample);
            }
        }
    }

    #[test]
    fn rejects_short_and_malformed_streams() {
        assert_eq!(decompress(&[0x81, 0x00], 10).unwrap_err().code(), "corrupt");
        assert_eq!(decompress(&[0x80, 1, 0, 0], 3).unwrap_err().code(), "corrupt");
        assert_eq!(decompress(&[0x01, b'a'], 5).unwrap_err().code(), "corrupt");
    }
}
