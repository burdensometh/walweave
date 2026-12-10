use std::io::{BufRead, Write};

use walweave::{Error, Result, MAX_BATCH_BYTES};

pub(crate) const MAX_REQUEST: usize = MAX_BATCH_BYTES * 2 + 32 * 1024;
// A follow commit can carry a full 32 MiB batch, whose hex encoding doubles
// the payload; leave room for the reply prefix.
pub(crate) const MAX_RESPONSE: usize = MAX_BATCH_BYTES * 2 + 64 * 1024;

pub(crate) fn append_hex(output: &mut String, bytes: &[u8]) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    for &value in bytes {
        output.push(DIGITS[(value >> 4) as usize] as char);
        output.push(DIGITS[(value & 15) as usize] as char);
    }
}

fn nibble(byte: u8) -> Result<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(Error::invalid("expected hex bytes")),
    }
}

pub(crate) fn decode_hex(input: &str, max: usize) -> Result<Vec<u8>> {
    if input == "_" {
        return Ok(Vec::new());
    }
    if input.len() % 2 != 0 {
        return Err(Error::invalid("hex field has odd length"));
    }
    if input.len() / 2 > max {
        return Err(Error::limit("hex field exceeds its byte limit"));
    }
    input
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| Ok(nibble(pair[0])? << 4 | nibble(pair[1])?))
        .collect()
}

pub(crate) fn read_line(reader: &mut impl BufRead, max: usize, line: &mut Vec<u8>) -> Result<bool> {
    line.clear();
    loop {
        let buffer = reader.fill_buf()?;
        if buffer.is_empty() {
            return if line.is_empty() {
                Ok(false)
            } else {
                Err(Error::invalid("incomplete command or reply line"))
            };
        }
        if let Some(position) = buffer.iter().position(|&byte| byte == b'\n') {
            if position > max.saturating_sub(line.len()) {
                return Err(Error::limit("protocol line exceeds maximum length"));
            }
            line.extend_from_slice(&buffer[..position]);
            reader.consume(position + 1);
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            return Ok(true);
        }
        let size = buffer.len();
        if size > max.saturating_sub(line.len()) {
            return Err(Error::limit("protocol line exceeds maximum length"));
        }
        line.extend_from_slice(buffer);
        reader.consume(size);
    }
}

pub(crate) fn write_line(writer: &mut impl Write, line: &str) -> Result<()> {
    writer.write_all(line.as_bytes())?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    Ok(())
}
