use std::str::SplitAsciiWhitespace;

use walweave::snapshot::{ReadRequest, ScanRequest, MAX_SCAN_ITEMS};
use walweave::{validate_key, Error, Mutation, Result, MAX_BATCH_BYTES, MAX_INGEST_BYTES, MAX_INGEST_MUTATIONS, MAX_KEY_BYTES, MAX_MUTATIONS, MAX_VALUE_BYTES};

use super::decode_hex;

pub(crate) enum Command {
    Ping,
    Commit(Vec<Mutation>),
    Get {
        key: Vec<u8>,
        request: ReadRequest,
    },
    MultiGet {
        keys: Vec<Vec<u8>>,
        request: ReadRequest,
    },
    Scan(ScanRequest),
    History {
        key: Vec<u8>,
        request: ReadRequest,
        limit: usize,
    },
    Open,
    Close(u64),
    Snapshots,
    Flush,
    Compact,
    Rotate,
    Plan,
    Clean(usize),
    Verify,
    Stats,
    Runs,
    Segments,
    Segment {
        id: u64,
        after: u64,
        limit: usize,
    },
    IngestOpen,
    IngestAdd {
        token: u64,
        mutations: Vec<Mutation>,
    },
    IngestCommit {
        token: u64,
    },
    IngestAbort {
        token: u64,
    },
    Ingest(Vec<Mutation>),
}

struct Fields<'a> {
    values: SplitAsciiWhitespace<'a>,
}

impl<'a> Fields<'a> {
    fn need(&mut self, label: &str) -> Result<&'a str> {
        self.values.next().ok_or_else(|| Error::invalid(format!("missing {label}")))
    }

    fn u64(&mut self, label: &str) -> Result<u64> {
        parse_number(self.need(label)?, label)
    }

    fn usize(&mut self, label: &str) -> Result<usize> {
        let number = self.u64(label)?;
        usize::try_from(number).map_err(|_| Error::invalid(format!("invalid {label}")))
    }

    fn key(&mut self) -> Result<Vec<u8>> {
        parse_key(self.need("key")?)
    }

    fn range_key(&mut self, label: &str) -> Result<Option<Vec<u8>>> {
        match self.need(label)? {
            "*" => Ok(None),
            text => parse_key(text).map(Some),
        }
    }

    fn view(&mut self) -> Result<ReadRequest> {
        let Some(raw) = self.values.next() else {
            return Ok(ReadRequest::Latest);
        };
        if raw == "latest" {
            Ok(ReadRequest::Latest)
        } else {
            Ok(ReadRequest::Snapshot(parse_number(raw, "snapshot token")?))
        }
    }

    fn complete(&mut self) -> Result<()> {
        if self.values.next().is_some() {
            return Err(Error::invalid("unexpected trailing arguments"));
        }
        Ok(())
    }
}

fn parse_number(value: &str, label: &str) -> Result<u64> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::invalid(format!("invalid {label}")));
    }
    value.parse().map_err(|_| Error::invalid(format!("invalid {label}")))
}

fn parse_key(value: &str) -> Result<Vec<u8>> {
    let raw = decode_hex(value, MAX_KEY_BYTES)?;
    validate_key(&raw)?;
    Ok(raw)
}

fn parse_batch(fields: &mut Fields<'_>, max: usize, byte_limit: usize) -> Result<Vec<Mutation>> {
    let count = fields.usize("batch count")?;
    if count == 0 || count > max {
        return Err(Error::invalid(format!("batch count must be 1..{max}")));
    }
    let mut result = Vec::with_capacity(count);
    let mut bytes = 0;
    for _ in 0..count {
        let key = fields.key()?;
        let change = match fields.need("batch value or -")? {
            "-" => Mutation::Delete { key },
            value => Mutation::Put { key, value: decode_hex(value, MAX_VALUE_BYTES)? },
        };
        bytes += change.input_bytes();
        if bytes > byte_limit {
            return Err(Error::limit(format!(
                "batch exceeds its {} MiB limit",
                byte_limit / (1024 * 1024)
            )));
        }
        result.push(change);
    }
    Ok(result)
}

fn parse_multi_get(fields: &mut Fields<'_>) -> Result<Command> {
    let count = fields.usize("key count")?;
    if !(1..=MAX_SCAN_ITEMS).contains(&count) {
        return Err(Error::invalid("multi-get key count must be 1..1024"));
    }
    let mut keys = Vec::with_capacity(count);
    for _ in 0..count {
        keys.push(fields.key()?);
    }
    Ok(Command::MultiGet {
        keys,
        request: fields.view()?,
    })
}

pub(crate) fn parse(line: &[u8]) -> Result<Command> {
    let input = std::str::from_utf8(line).map_err(|_| Error::invalid("command must be ASCII"))?;
    if !input.is_ascii() || input.bytes().any(|b| b.is_ascii_control() && b != b'\t') {
        return Err(Error::invalid("command contains an invalid character"));
    }
    let mut fields = Fields { values: input.split_ascii_whitespace() };
    let command = match fields.need("command")? {
        "PING" => Command::Ping,
        "PUT" => {
            let key = fields.key()?;
            let value = decode_hex(fields.need("value")?, MAX_VALUE_BYTES)?;
            Command::Commit(vec![Mutation::Put { key, value }])
        }
        "DELETE" => Command::Commit(vec![Mutation::Delete { key: fields.key()? }]),
        "BATCH" => Command::Commit(parse_batch(&mut fields, MAX_MUTATIONS, MAX_BATCH_BYTES)?),
        "INGEST" => Command::Ingest(parse_batch(&mut fields, MAX_INGEST_MUTATIONS, MAX_INGEST_BYTES)?),
        "INGEST-OPEN" => Command::IngestOpen,
        "INGEST-ADD" => Command::IngestAdd {
            token: fields.u64("bulk load token")?,
            mutations: parse_batch(&mut fields, MAX_MUTATIONS, MAX_INGEST_BYTES)?,
        },
        "INGEST-COMMIT" => Command::IngestCommit {
            token: fields.u64("bulk load token")?,
        },
        "INGEST-ABORT" => Command::IngestAbort {
            token: fields.u64("bulk load token")?,
        },
        "GET" => Command::Get { key: fields.key()?, request: fields.view()? },
        "MULTIGET" => parse_multi_get(&mut fields)?,
        "SCAN" => Command::Scan(ScanRequest {
            start: fields.range_key("start key or *")?,
            end: fields.range_key("end key or *")?,
            limit: fields.usize("scan limit")?,
            view: fields.view()?,
        }),
        "HISTORY" => Command::History {
            key: fields.key()?,
            limit: fields.usize("history limit")?,
            request: fields.view()?,
        },
        "OPEN" => Command::Open,
        "CLOSE" => Command::Close(fields.u64("snapshot token")?),
        "SNAPSHOTS" => Command::Snapshots,
        "FLUSH" => Command::Flush,
        "COMPACT" => Command::Compact,
        "ROTATE" => Command::Rotate,
        "PLAN" => Command::Plan,
        "CLEAN" => Command::Clean(fields.usize("clean limit")?),
        "VERIFY" => Command::Verify,
        "STATS" => Command::Stats,
        "RUNS" => Command::Runs,
        "SEGMENTS" => Command::Segments,
        "SEGMENT" => Command::Segment {
            id: fields.u64("segment id")?,
            after: fields.u64("inclusive byte offset")?,
            limit: fields.usize("segment record limit")?,
        },
        _ => return Err(Error::invalid("unknown command")),
    };
    fields.complete()?;
    if let Command::Scan(request) = &command {
        if request.limit > MAX_SCAN_ITEMS {
            return Err(Error::invalid("scan limit exceeds 1024"));
        }
    }
    Ok(command)
}
