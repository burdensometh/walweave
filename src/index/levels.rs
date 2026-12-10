use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;

use crate::codec::{open_new, require_frame, write_frame, Decoder, Encoder, FRAME_OVERHEAD};
use crate::value::Reference;
use crate::{Error, Result, MAX_KEY_BYTES};

use super::{Row, RunInfo, Version};

const HEADER_MAGIC: &[u8; 8] = b"WWRUN001";
const FRAME_MAGIC: [u8; 4] = *b"WWR1";
pub(super) const HEADER_BYTES: u64 = 16;
const MAX_ROW: usize = 4 + MAX_KEY_BYTES + 8 + 1 + 24;

fn encode(row: &Row) -> Result<Vec<u8>> {
    let mut output = Encoder::new(MAX_ROW);
    output.sized(&row.key)?;
    output.u64(row.version.sequence);
    if let Some(reference) = row.version.reference {
        output.byte(1);
        reference.encode(&mut output);
    } else {
        output.byte(0);
    }
    Ok(output.finish())
}

fn decode(payload: &[u8]) -> Result<Row> {
    let mut input = Decoder::new(payload, "index row");
    let key = input.sized(MAX_KEY_BYTES)?.to_vec();
    let sequence = input.u64()?;
    let reference = match input.byte()? {
        0 => None,
        1 => Some(Reference::decode(&mut input)?),
        _ => return Err(Error::corrupt("unknown index row kind")),
    };
    input.done()?;
    if key.is_empty() || sequence == 0 {
        return Err(Error::corrupt("index row has no owner"));
    }
    Ok(Row {
        key,
        version: Version { sequence, reference },
    })
}

pub(super) fn write(path: &Path, id: u64, rows: impl Iterator<Item = Row>) -> Result<RunInfo> {
    let file = open_new(path)?;
    let mut writer = BufWriter::new(file);
    writer.write_all(HEADER_MAGIC)?;
    writer.write_all(&id.to_le_bytes())?;
    let mut info = RunInfo { id, rows: 0, bytes: HEADER_BYTES };
    for row in rows {
        let bytes = encode(&row)?;
        write_frame(&mut writer, FRAME_MAGIC, &bytes)?;
        info.bytes += bytes.len() as u64 + FRAME_OVERHEAD;
        info.rows += 1;
    }
    writer.flush()?;
    writer.get_ref().sync_all()?;
    Ok(info)
}

pub(super) fn read(path: &Path, info: RunInfo, row_sink: impl FnMut(Row) -> Result<()>) -> Result<()> {
    let label = format!("index run {}", info.id);
    let file = File::open(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            Error::corrupt(format!("{label} is missing"))
        } else {
            error.into()
        }
    })?;
    read_held(info, &file, row_sink)
}

pub(super) fn read_held(info: RunInfo, file: &File, mut row_sink: impl FnMut(Row) -> Result<()>) -> Result<()> {
    let label = format!("index run {}", info.id);
    if file.metadata()?.len() != info.bytes {
        return Err(Error::corrupt(format!("{label} size differs from catalog")));
    }
    let mut reader = BufReader::new(file);
    let mut header = [0; HEADER_BYTES as usize];
    reader.read_exact(&mut header)?;
    if &header[..8] != HEADER_MAGIC || header[8..] != info.id.to_le_bytes() {
        return Err(Error::corrupt(format!("{label} identity")));
    }
    let mut last: Option<(Vec<u8>, u64)> = None;
    let mut position = HEADER_BYTES;
    for _ in 0..info.rows {
        let frame = require_frame(&mut reader, FRAME_MAGIC, position, info.bytes, MAX_ROW, &label)?;
        position = frame.end;
        let row = decode(&frame.bytes)?;
        let order = (row.key.clone(), row.version.sequence);
        if last.as_ref().is_some_and(|previous| previous >= &order) {
            return Err(Error::corrupt(format!("{label} rows are not strictly ordered")));
        }
        last = Some(order);
        row_sink(row)?;
    }
    if position != info.bytes {
        return Err(Error::corrupt(format!("{label} has uncatalogued bytes")));
    }
    Ok(())
}
