use std::str::SplitAsciiWhitespace;

use walweave::snapshot::{MAX_NAME_BYTES, MAX_SCAN_ITEMS};
use walweave::{validate_key, Error, Mutation, Result, MAX_BATCH_BYTES, MAX_KEY_BYTES, MAX_MUTATIONS, MAX_VALUE_BYTES};

use super::decode_hex;

/// A wire-level view. A name is resolved to a token by the reply layer, so
/// the storage API keeps its small `Copy` read request type.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum View {
    Latest,
    Token(u64),
    Named(Vec<u8>),
}

pub(crate) enum Command {
    Ping,
    Commit(Vec<Mutation>),
    Get {
        key: Vec<u8>,
        view: View,
    },
    MultiGet {
        keys: Vec<Vec<u8>>,
        view: View,
    },
    Scan {
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        limit: usize,
        view: View,
    },
    History {
        key: Vec<u8>,
        view: View,
        limit: usize,
    },
    Open,
    Save(Vec<u8>),
    Close(u64),
    CloseName(Vec<u8>),
    Release(Vec<u8>),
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

    /// A view is `latest` (default), a numeric token, or a read point name.
    /// `@`-prefixed text is a hex name; other non-numeric text is a raw name.
    fn view(&mut self) -> Result<View> {
        let Some(raw) = self.values.next() else {
            return Ok(View::Latest);
        };
        if raw == "latest" {
            Ok(View::Latest)
        } else if let Some(hex) = raw.strip_prefix('@') {
            Ok(View::Named(parse_name(hex, true)?))
        } else if raw.bytes().all(|byte| byte.is_ascii_digit()) && !raw.is_empty() {
            Ok(View::Token(parse_number(raw, "snapshot token")?))
        } else {
            Ok(View::Named(parse_name(raw, false)?))
        }
    }

    fn name(&mut self, label: &str) -> Result<Vec<u8>> {
        let raw = self.need(label)?;
        parse_wire_name(raw)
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

/// A saved name is 1..MAX_NAME_BYTES of arbitrary bytes; with `hex` set the
/// text decodes from hex, otherwise it is used verbatim.
fn parse_name(text: &str, hex: bool) -> Result<Vec<u8>> {
    let name = if hex { decode_hex(text, MAX_NAME_BYTES)? } else { text.as_bytes().to_vec() };
    walweave::snapshot::validate_name(&name)?;
    Ok(name)
}

/// Parse a name given to a command that creates or removes one. A numeric
/// token is never a valid name, so a raw all-digit word would be unreadable in
/// a view; require the `@hex` spelling for such names.
fn parse_wire_name(raw: &str) -> Result<Vec<u8>> {
    match raw.strip_prefix('@') {
        Some(hex) => parse_name(hex, true),
        None if !raw.is_empty() && raw.bytes().all(|byte| byte.is_ascii_digit()) => Err(
            Error::invalid("numeric read point names must use the @hex form so views stay unambiguous"),
        ),
        None => parse_name(raw, false),
    }
}

fn parse_batch(fields: &mut Fields<'_>) -> Result<Vec<Mutation>> {
    let count = fields.usize("batch count")?;
    if count == 0 || count > MAX_MUTATIONS {
        return Err(Error::invalid("batch count must be 1..1024"));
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
        if bytes > MAX_BATCH_BYTES {
            return Err(Error::limit("batch exceeds 32 MiB"));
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
        view: fields.view()?,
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
        "BATCH" => Command::Commit(parse_batch(&mut fields)?),
        "GET" => Command::Get { key: fields.key()?, view: fields.view()? },
        "MULTIGET" => parse_multi_get(&mut fields)?,
        "SCAN" => Command::Scan {
            start: fields.range_key("start key or *")?,
            end: fields.range_key("end key or *")?,
            limit: fields.usize("scan limit")?,
            view: fields.view()?,
        },
        "HISTORY" => Command::History {
            key: fields.key()?,
            limit: fields.usize("history limit")?,
            view: fields.view()?,
        },
        "OPEN" => match fields.values.next() {
            Some(raw) => Command::Save(parse_wire_name(raw)?),
            None => Command::Open,
        },
        "SAVE" => Command::Save(fields.name("read point name")?),
        "CLOSE" => {
            let raw = fields.need("snapshot token or name")?;
            if !raw.is_empty() && raw.bytes().all(|byte| byte.is_ascii_digit()) {
                Command::Close(parse_number(raw, "snapshot token")?)
            } else {
                Command::CloseName(parse_wire_name(raw)?)
            }
        }
        "RELEASE" => Command::Release(fields.name("read point name")?),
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
    if let Command::Scan { limit, .. } = &command {
        if *limit > MAX_SCAN_ITEMS {
            return Err(Error::invalid("scan limit exceeds 1024"));
        }
    }
    Ok(command)
}
