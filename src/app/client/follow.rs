//! Resumable follow consumer used by `walweave follow`.
//!
//! The consumer opens a server-side follow lease at the cursor stored in its
//! checkpoint file (or `--from`), fetches one commit at a time, emits every
//! mutation, acknowledges the commit, and atomically advances the checkpoint.
//! A connection drop is recovered by rerunning the command: the checkpoint
//! still names the last acknowledged commit, so the server replays the next
//! commit with its original bytes. A `gap` reply is fatal and is reported
//! instead of skipping ahead.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::time::Duration;

use walweave::{validate_key, Error, Result, MAX_KEY_BYTES, MAX_VALUE_BYTES};

use super::super::arguments::FollowSettings;
use super::super::protocol::decode_hex;
use super::wire::Session;

struct CommitField<'a> {
    key_hex: &'a str,
    value_field: &'a str,
    deleted: bool,
}

struct CommitReply<'a> {
    sequence: u64,
    fields: Vec<CommitField<'a>>,
}

fn parse_commit_reply(line: &str) -> Result<CommitReply<'_>> {
    let tokens: Vec<&str> = line.split_ascii_whitespace().collect();
    if tokens.len() < 5 || tokens[0] != "OK" || tokens[1] != "FOLLOW" || tokens[2] != "COMMIT" {
        return Err(Error::corrupt(format!("unexpected FOLLOW reply: {line}")));
    }
    let sequence = tokens[3]
        .parse::<u64>()
        .map_err(|_| Error::corrupt("FOLLOW reply has invalid sequence"))?;
    let count = tokens[4]
        .parse::<usize>()
        .map_err(|_| Error::corrupt("FOLLOW reply has invalid change count"))?;
    if count == 0 || count > 1024 {
        return Err(Error::corrupt("FOLLOW reply change count is out of range"));
    }
    let mut fields = Vec::with_capacity(count);
    let mut position = 5;
    for _ in 0..count {
        let key_hex = tokens
            .get(position)
            .copied()
            .ok_or_else(|| Error::corrupt("FOLLOW commit is missing a key field"))?;
        position += 1;
        let value_field = tokens
            .get(position)
            .copied()
            .ok_or_else(|| Error::corrupt("FOLLOW commit is missing a value field"))?;
        position += 1;
        let key = decode_hex(key_hex, MAX_KEY_BYTES)?;
        validate_key(&key)?;
        let deleted = value_field == "-";
        if !deleted && value_field != "_" {
            decode_hex(value_field, MAX_VALUE_BYTES)?;
        }
        fields.push(CommitField { key_hex, value_field, deleted });
    }
    if position != tokens.len() {
        return Err(Error::corrupt("FOLLOW commit reply has trailing fields"));
    }
    Ok(CommitReply { sequence, fields })
}

fn load_cursor(path: Option<&Path>, fallback: u64) -> Result<u64> {
    let Some(path) = path else {
        return Ok(fallback);
    };
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(fallback),
        Err(error) => return Err(error.into()),
    };
    let text = text.trim();
    if text.is_empty() {
        return Ok(fallback);
    }
    text.parse::<u64>()
        .map_err(|_| Error::invalid(format!("cursor file {} contains an invalid sequence", path.display())))
}

fn save_cursor(path: &Path, cursor: u64) -> Result<()> {
    let parent = path.parent().filter(|dir| !dir.as_os_str().is_empty()).unwrap_or_else(|| Path::new("."));
    let temporary = parent.join(format!(
        ".{}.walweave-follow-{}-{}",
        path.file_name().map(|name| name.to_string_lossy().into_owned()).unwrap_or_else(|| "cursor".into()),
        std::process::id(),
        cursor,
    ));
    {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&temporary)?;
        writeln!(file, "{cursor}")?;
        file.sync_all()?;
    }
    fs::rename(&temporary, path)?;
    if let Ok(directory) = fs::File::open(parent) {
        directory.sync_all()?;
    }
    Ok(())
}

fn open_lease(session: &mut Session, cursor: u64, name: Option<&str>) -> Result<u64> {
    let mut command = format!("FOLLOW OPEN {cursor}");
    if let Some(name) = name {
        command.push(' ');
        command.push_str(name);
    }
    let reply = session.exchange(&command)?;
    reply.check()?;
    let tokens: Vec<&str> = reply.line.split_ascii_whitespace().collect();
    // OK FOLLOW OPEN <token> <cursor> <head> [name]
    if tokens.len() < 5 || tokens[0] != "OK" || tokens[1] != "FOLLOW" || tokens[2] != "OPEN" {
        return Err(Error::corrupt(format!("unexpected FOLLOW OPEN reply: {}", reply.line)));
    }
    tokens[3]
        .parse::<u64>()
        .map_err(|_| Error::corrupt("FOLLOW OPEN reply has invalid token"))
}

fn emit_tsv(sequence: u64, fields: &[CommitField<'_>]) -> Result<()> {
    let stdout = std::io::stdout();
    let mut output = stdout.lock();
    for field in fields {
        let kind = if field.deleted { 'D' } else { 'P' };
        // Payload column: hex bytes for a non-empty put, `-` for a deletion,
        // and an empty field for a zero-length put.
        let payload = if field.deleted {
            "-"
        } else if field.value_field == "_" {
            ""
        } else {
            field.value_field
        };
        writeln!(output, "event\t{sequence}\t{kind}\t{}\t{payload}", field.key_hex)?;
    }
    output.flush()?;
    Ok(())
}

/// Run the consumer until `--once`/`--max-commits` completes or the stream
/// fails. Returns the number of commits emitted in this invocation.
pub(super) fn run(session: &mut Session, settings: FollowSettings) -> Result<u64> {
    let mut cursor = load_cursor(settings.cursor_file.as_deref(), settings.from)?;
    let token = open_lease(session, cursor, settings.name.as_deref())?;
    let mut emitted = 0u64;
    let poll = Duration::from_millis(settings.poll_millis);

    let finish = |session: &mut Session, token: u64| -> Result<()> {
        let _ = session.exchange(&format!("FOLLOW CLOSE {token}"));
        Ok(())
    };

    loop {
        let reply = session.exchange(&format!("FOLLOW NEXT {token}"))?;
        if !reply.ok {
            // A gap (or any server rejection) must surface, never be skipped.
            reply.check()?;
            unreachable!("Reply::check returns Err for non-OK replies");
        }
        let line = reply.line;
        if line.split_ascii_whitespace().nth(2) == Some("EMPTY") {
            if settings.once {
                finish(session, token)?;
                return Ok(0);
            }
            std::thread::sleep(poll);
            continue;
        }
        if line.contains(" FOLLOW PAGE ") {
            return Err(Error::corrupt("follow client requested one commit but received a page"));
        }
        let commit = parse_commit_reply(&line)?;
        if settings.wire_format {
            println!("{line}");
        } else {
            emit_tsv(commit.sequence, &commit.fields)?;
        }

        let ack = session.exchange(&format!("FOLLOW ACK {token} {}", commit.sequence))?;
        ack.check()?;
        cursor = commit.sequence;
        if let Some(path) = &settings.cursor_file {
            save_cursor(path, cursor)?;
        }
        emitted += 1;

        if settings.once || settings.max_commits.is_some_and(|limit| emitted >= limit) {
            finish(session, token)?;
            return Ok(emitted);
        }
    }
}
