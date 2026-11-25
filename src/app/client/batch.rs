use std::collections::BTreeSet;
use std::fs::File;
use std::io::BufReader;
use std::path::Path;

use walweave::{Error, Result, MAX_BATCH_BYTES, MAX_MUTATIONS, MAX_VALUE_BYTES};

use super::super::protocol::{append_hex, read_line};
use super::files::{append_value, key, read_value};
use super::wire::Session;

const MAX_MANIFEST_LINE: usize = 4096;

pub(super) fn submit(session: &mut Session, manifest: &Path) -> Result<()> {
    let mut reader = BufReader::new(File::open(manifest)?);
    let mut line = Vec::new();
    let mut number = 0;
    let mut count = 0;
    let mut total_bytes = 0;
    let mut request_body = String::new();
    let mut unique = BTreeSet::new();
    let directory = manifest.parent().unwrap_or_else(|| Path::new("."));
    while read_line(&mut reader, MAX_MANIFEST_LINE, &mut line)? {
        number += 1;
        let text = std::str::from_utf8(&line).map_err(|_| invalid(number, "expected UTF-8"))?.trim();
        if text.is_empty() || text.starts_with('#') {
            continue;
        }
        if count == MAX_MUTATIONS {
            return Err(Error::limit("batch file exceeds 1024 mutations"));
        }
        let (verb, rest) = word(text).ok_or_else(|| invalid(number, "expected operation and hex key"))?;
        let (key_text, value_path) = word(rest).unwrap_or((rest, ""));
        let key = key(key_text).map_err(|error| invalid(number, error))?;
        if !unique.insert(key.clone()) {
            return Err(invalid(number, "duplicate key"));
        }
        total_bytes += key.len();
        if total_bytes > MAX_BATCH_BYTES {
            return Err(Error::limit("batch file exceeds 32 MiB"));
        }
        request_body.push(' ');
        append_hex(&mut request_body, &key);
        request_body.push(' ');
        match verb {
            "PUT" if !value_path.is_empty() => {
                let path = directory.join(value_path);
                let limit = (MAX_BATCH_BYTES - total_bytes).min(MAX_VALUE_BYTES);
                let bytes = read_value(&path, limit).map_err(|error| invalid(number, error))?;
                total_bytes += bytes.len();
                append_value(&mut request_body, &bytes);
            }
            "DELETE" if value_path.is_empty() => request_body.push('-'),
            "PUT" => return Err(invalid(number, "PUT requires a value path")),
            "DELETE" => return Err(invalid(number, "DELETE only takes a key")),
            _ => return Err(invalid(number, "expected PUT or DELETE")),
        }
        count += 1;
    }
    if count == 0 {
        return Err(Error::invalid("batch file contains no operations"));
    }
    let reply = session.exchange(&format!("BATCH {count}{request_body}"))?;
    reply.check()?;
    println!("{}", reply.line);
    Ok(())
}

fn word(text: &str) -> Option<(&str, &str)> {
    let (head, rest) = text.split_once(char::is_whitespace)?;
    Some((head, rest.trim_start()))
}

fn invalid(line: usize, reason: impl std::fmt::Display) -> Error {
    Error::invalid(format!("manifest line {line}: {reason}"))
}
