use std::collections::BTreeSet;
use std::fs::File;
use std::io::BufReader;
use std::path::{Path, PathBuf};

use walweave::{Error, Result, MAX_BATCH_BYTES, MAX_INGEST_BYTES, MAX_INGEST_MUTATIONS,
               MAX_MUTATIONS, MAX_VALUE_BYTES};

use super::super::protocol::{append_hex, read_line, MAX_REQUEST};
use super::files::{append_value, key, read_value};
use super::wire::Session;

const MAX_MANIFEST_LINE: usize = 4096;

/// One parsed manifest line, either committed immediately or staged.
struct Entry {
    key: Vec<u8>,
    value: Option<Vec<u8>>,
}

struct Manifest {
    reader: BufReader<File>,
    line: Vec<u8>,
    directory: PathBuf,
    number: usize,
    total_bytes: usize,
    limit: usize,
    records: usize,
    unique: BTreeSet<Vec<u8>>,
    count: usize,
}

impl Manifest {
    fn open(manifest: &Path, limit: usize, records: usize) -> Result<Self> {
        Ok(Self {
            reader: BufReader::new(File::open(manifest)?),
            line: Vec::new(),
            directory: manifest.parent().unwrap_or_else(|| Path::new(".")).to_owned(),
            number: 0,
            total_bytes: 0,
            limit,
            records,
            unique: BTreeSet::new(),
            count: 0,
        })
    }

    fn next(&mut self) -> Result<Option<Entry>> {
        loop {
            if !read_line(&mut self.reader, MAX_MANIFEST_LINE, &mut self.line)? {
                return Ok(None);
            }
            self.number += 1;
            let text = std::str::from_utf8(&self.line)
                .map_err(|_| invalid(self.number, "expected UTF-8"))?
                .trim();
            if text.is_empty() || text.starts_with('#') {
                continue;
            }
            if self.count == self.records {
                return Err(Error::limit(format!("batch file exceeds {} mutations", self.records)));
            }
            let (verb, rest) = word(text).ok_or_else(|| invalid(self.number, "expected operation and hex key"))?;
            let (key_text, value_path) = word(rest).unwrap_or((rest, ""));
            let key = key(key_text).map_err(|error| invalid(self.number, error))?;
            if !self.unique.insert(key.clone()) {
                return Err(invalid(self.number, "duplicate key"));
            }
            self.total_bytes += key.len();
            if self.total_bytes > self.limit {
                return Err(Error::limit("batch file exceeds its byte budget"));
            }
            let value = match verb {
                "PUT" if !value_path.is_empty() => {
                    let path = self.directory.join(value_path);
                    let budget = self.limit - self.total_bytes;
                    let bytes = read_value(&path, budget.min(MAX_VALUE_BYTES))
                        .map_err(|error| invalid(self.number, error))?;
                    self.total_bytes += bytes.len();
                    Some(bytes)
                }
                "DELETE" if value_path.is_empty() => None,
                "PUT" => return Err(invalid(self.number, "PUT requires a value path")),
                "DELETE" => return Err(invalid(self.number, "DELETE only takes a key")),
                _ => return Err(invalid(self.number, "expected PUT or DELETE")),
            };
            self.count += 1;
            return Ok(Some(Entry { key, value }));
        }
    }
}

fn append(entry: &Entry, body: &mut String) {
    body.push(' ');
    append_hex(body, &entry.key);
    body.push(' ');
    match &entry.value {
        Some(bytes) => append_value(body, bytes),
        None => body.push('-'),
    }
}

/// `batch-file`: each manifest is one interactive BATCH commit.
pub(super) fn submit(session: &mut Session, manifest: &Path) -> Result<()> {
    let mut source = Manifest::open(manifest, MAX_BATCH_BYTES, MAX_MUTATIONS)?;
    let mut request_body = String::new();
    while let Some(entry) = source.next()? {
        append(&entry, &mut request_body);
    }
    if source.count == 0 {
        return Err(Error::invalid("batch file contains no operations"));
    }
    if source.total_bytes > MAX_BATCH_BYTES {
        return Err(Error::limit("batch exceeds 32 MiB"));
    }
    let reply = session.exchange(&format!("BATCH {}{request_body}", source.count))?;
    reply.check()?;
    println!("{}", reply.line);
    Ok(())
}

/// `ingest-file`: stream one atomic bulk load in bounded chunks.
pub(super) fn ingest(session: &mut Session, manifest: &Path) -> Result<()> {
    let mut source = Manifest::open(manifest, MAX_INGEST_BYTES, MAX_INGEST_MUTATIONS)?;
    let open = session.exchange("INGEST-OPEN")?;
    open.check()?;
    let token = open.line
        .split_ascii_whitespace()
        .nth(2)
        .ok_or_else(|| Error::corrupt("INGEST-OPEN reply has no token"))?
        .parse::<u64>()
        .map_err(|_| Error::corrupt("INGEST-OPEN reply has an invalid token"))?;
    let outcome = (|| {
        // A chunk ends at 1024 records or when one more record would exceed
        // the one-line request limit; values can be large.
        let mut chunk = String::new();
        let mut chunked = 0;
        while let Some(entry) = source.next()? {
            let mut field = String::new();
            append(&entry, &mut field);
            if chunked == MAX_MUTATIONS || (!chunk.is_empty() && chunk.len() + field.len() > MAX_REQUEST) {
                transmit(session, token, chunked, &chunk)?;
                chunk.clear();
                chunked = 0;
            }
            chunk.push_str(&field);
            chunked += 1;
        }
        if chunked > 0 {
            transmit(session, token, chunked, &chunk)?;
        }
        if source.count == 0 {
            return Err(Error::invalid("batch file contains no operations"));
        }
        let reply = session.exchange(&format!("INGEST-COMMIT {token}"))?;
        reply.check()?;
        let line = reply.line.clone();
        println!("{line}");
        Ok(())
    })();
    if outcome.is_err() {
        // Best effort: an interrupted load must not stay open or keep files.
        let _ = session.exchange(&format!("INGEST-ABORT {token}"));
    }
    outcome
}

fn transmit(session: &mut Session, token: u64, count: usize, body: &str) -> Result<()> {
    let reply = session.exchange(&format!("INGEST-ADD {token} {count}{body}"))?;
    reply.check()
}

fn word(text: &str) -> Option<(&str, &str)> {
    let (head, rest) = text.split_once(char::is_whitespace)?;
    Some((head, rest.trim_start()))
}

fn invalid(line: usize, reason: impl std::fmt::Display) -> Error {
    Error::invalid(format!("manifest line {line}: {reason}"))
}
