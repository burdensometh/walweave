use std::collections::BTreeSet;
use std::ffi::{OsStr, OsString};
use std::path::PathBuf;
use std::time::Duration;

use walweave::recovery::{AuditOptions, Boundary, Options, StopAt};
use walweave::{Error, Result};

use super::offline::{self, Output};

pub(super) const HELP: &str = concat!(
    "walweave serve --db DIR --socket PATH [--segment-bytes N] [--workers N] [--idle-seconds N] [--stop-at PHASE]\n",
    "walweave call --socket PATH COMMAND [ARG ...]\n",
    "walweave pipe --socket PATH\n",
    "walweave put-file --socket PATH KEY_HEX VALUE_PATH\n",
    "walweave get-file --socket PATH KEY_HEX OUTPUT_PATH [latest|SNAPSHOT] [--replace]\n",
    "walweave batch-file --socket PATH MANIFEST_PATH\n",
    "walweave follow --socket PATH [--cursor FILE] [--from SEQ] [--name NAME] \\\n",
    "                [--once] [--max-commits N] [--poll-ms MS] [--format tsv|wire]\n",
    "walweave audit --db DIR [--max-findings N] [--journal-frames N] [--output text|tsv]\n",
    "walweave trace --db DIR KEY_HEX [--limit N]\n",
    "walweave backup --db DIR --archive FILE\n",
    "walweave restore --archive FILE --db DIR\n",
    "walweave boundaries\n",
);

pub(super) enum Action {
    Serve(ServerSettings),
    Client(ClientSettings),
    Offline(offline::Action),
    Trace { db: PathBuf, key: String, limit: usize },
    Boundaries,
    Help,
}

pub(super) struct ServerSettings {
    pub(super) db: PathBuf,
    pub(super) socket: PathBuf,
    pub(super) options: Options,
    pub(super) workers: usize,
    pub(super) idle: Duration,
}

pub(super) struct ClientSettings {
    pub(super) socket: PathBuf,
    pub(super) mode: ClientMode,
}

pub(super) enum ClientMode {
    Call(String),
    Pipe,
    PutFile {
        key: String,
        path: PathBuf,
    },
    GetFile {
        key: String,
        path: PathBuf,
        view: String,
        replace: bool,
    },
    BatchFile(PathBuf),
    Follow(FollowSettings),
}

pub(super) struct FollowSettings {
    pub(super) cursor_file: Option<PathBuf>,
    pub(super) from: u64,
    pub(super) name: Option<String>,
    pub(super) once: bool,
    pub(super) max_commits: Option<u64>,
    pub(super) poll_millis: u64,
    pub(super) wire_format: bool,
}

struct Arguments {
    values: std::iter::Peekable<std::vec::IntoIter<OsString>>,
}

impl Arguments {
    fn next(&mut self, label: &str) -> Result<OsString> {
        self.values.next().ok_or_else(|| Error::invalid(format!("missing {label}")))
    }

    fn text(&mut self, label: &str) -> Result<String> {
        self.next(label)?.into_string().map_err(|_| Error::invalid(format!("{label} must be UTF-8")))
    }

    fn path(&mut self, label: &str) -> Result<PathBuf> {
        let path = self.next(label)?;
        if path.is_empty() {
            return Err(Error::invalid(format!("{label} is empty")));
        }
        Ok(PathBuf::from(path))
    }

    fn integer(&mut self, label: &str, min: u64, max: u64) -> Result<u64> {
        let raw = self.text(label)?;
        let number = raw.parse::<u64>().map_err(|_| Error::invalid(format!("invalid {label}")))?;
        if !(min..=max).contains(&number) {
            return Err(Error::invalid(format!("{label} must be {min}..{max}")));
        }
        Ok(number)
    }

    fn take_if(&mut self, value: &str) -> bool {
        if self
            .values
            .peek()
            .is_some_and(|argument| argument.as_os_str() == OsStr::new(value))
        {
            self.values.next();
            return true;
        }
        false
    }

    fn finish(&mut self) -> Result<()> {
        if self.values.next().is_some() {
            return Err(Error::invalid("unexpected command line arguments"));
        }
        Ok(())
    }
}

pub(super) fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Action> {
    let values = args.into_iter().collect::<Vec<_>>().into_iter().peekable();
    let mut args = Arguments { values };
    if args.values.peek().is_none() || args.take_if("--help") || args.take_if("-h") {
        return Ok(Action::Help);
    }
    let command = args.text("command")?;
    let action = match command.as_str() {
        "serve" => Action::Serve(parse_server(&mut args)?),
        "call" | "pipe" | "put-file" | "get-file" | "batch-file" | "follow" => {
            Action::Client(parse_client(&mut args, &command)?)
        }
        "audit" => Action::Offline(parse_audit(&mut args)?),
        "trace" => parse_trace(&mut args)?,
        "backup" | "restore" => Action::Offline(parse_archive(&mut args, &command)?),
        "boundaries" => Action::Boundaries,
        _ => return Err(Error::invalid(format!("unknown command {command}; see --help"))),
    };
    args.finish()?;
    Ok(action)
}

fn parse_server(args: &mut Arguments) -> Result<ServerSettings> {
    let mut db = None;
    let mut socket = None;
    let mut options = Options::default();
    let mut workers = 4;
    let mut idle = Duration::from_secs(20);
    let mut seen = BTreeSet::new();
    while args.values.peek().is_some() {
        let field = args.text("serve option")?;
        if !seen.insert(field.clone()) {
            return Err(Error::invalid(format!("duplicate serve option {field}")));
        }
        match field.as_str() {
            "--db" => db = Some(args.path("data directory")?),
            "--socket" => socket = Some(args.path("socket path")?),
            "--segment-bytes" => {
                options.segment_target = args.integer("segment size", 4096, 64 * 1024 * 1024)?;
            }
            "--workers" => workers = args.integer("worker count", 1, 16)? as usize,
            "--idle-seconds" => idle = Duration::from_secs(args.integer("idle seconds", 1, 600)?),
            "--stop-at" => options.stop_at = Some(StopAt(args.text("boundary")?.parse::<Boundary>()?)),
            _ => return Err(Error::invalid(format!("unknown serve option {field}"))),
        }
    }
    Ok(ServerSettings {
        db: db.ok_or_else(|| Error::invalid("serve requires --db"))?,
        socket: socket.ok_or_else(|| Error::invalid("serve requires --socket"))?,
        options,
        workers,
        idle,
    })
}

fn parse_client(args: &mut Arguments, command: &str) -> Result<ClientSettings> {
    if !args.take_if("--socket") {
        return Err(Error::invalid("client command requires --socket PATH first"));
    }
    let socket = args.path("socket path")?;
    let mode = match command {
        "call" => {
            let mut line = args.text("protocol command")?;
            while args.values.peek().is_some() {
                line.push(' ');
                line.push_str(&args.text("protocol argument")?);
            }
            ClientMode::Call(line)
        }
        "pipe" => ClientMode::Pipe,
        "put-file" => ClientMode::PutFile {
            key: args.text("hex key")?,
            path: args.path("input file")?,
        },
        "get-file" => {
            let key = args.text("hex key")?;
            let path = args.path("output file")?;
            let view = match args.values.peek() {
                Some(value) if value.as_os_str() != OsStr::new("--replace") => args.text("view")?,
                _ => "latest".into(),
            };
            let replace = args.take_if("--replace");
            ClientMode::GetFile { key, path, view, replace }
        }
        "batch-file" => ClientMode::BatchFile(args.path("batch manifest path")?),
        "follow" => ClientMode::Follow(parse_follow_options(args)?),
        _ => unreachable!("caller only routes known client commands"),
    };
    Ok(ClientSettings { socket, mode })
}

fn parse_follow_options(args: &mut Arguments) -> Result<FollowSettings> {
    let mut cursor_file = None;
    let mut from = 0u64;
    let mut name = None;
    let mut once = false;
    let mut max_commits = None;
    let mut poll_millis = 200u64;
    let mut wire_format = false;
    while args.values.peek().is_some() {
        let flag = args.text("follow option")?;
        match flag.as_str() {
            "--cursor" => cursor_file = Some(args.path("cursor file")?),
            "--from" => from = args.integer("initial cursor", 0, u64::MAX)?,
            "--name" => name = Some(args.text("consumer name")?),
            "--once" => once = true,
            "--max-commits" => max_commits = Some(args.integer("maximum commits", 1, 1_000_000)?),
            "--poll-ms" => poll_millis = args.integer("poll interval milliseconds", 10, 5_000)?,
            "--format" => match args.text("output format")?.as_str() {
                "tsv" => wire_format = false,
                "wire" => wire_format = true,
                value => return Err(Error::invalid(format!("follow format must be tsv or wire, got {value}"))),
            },
            _ => return Err(Error::invalid(format!("unknown follow option {flag}"))),
        }
    }
    Ok(FollowSettings {
        cursor_file,
        from,
        name,
        once,
        max_commits,
        poll_millis,
        wire_format,
    })
}

fn parse_audit(args: &mut Arguments) -> Result<offline::Action> {
    let mut root = None;
    let mut options = AuditOptions::default();
    let mut output = Output::default();
    let mut seen = BTreeSet::new();
    while args.values.peek().is_some() {
        let flag = args.text("audit option")?;
        if !seen.insert(flag.clone()) {
            return Err(Error::invalid(format!("duplicate audit option {flag}")));
        }
        match flag.as_str() {
            "--db" => root = Some(args.path("data directory")?),
            "--max-findings" => {
                options.max_findings = args.integer("maximum findings", 0, 20_000)? as usize;
            }
            "--journal-frames" => {
                options.journal_frames = args.integer("journal frames", 0, 4096)? as usize;
            }
            "--output" => output = Output::parse(&args.text("output style")?)?,
            _ => return Err(Error::invalid(format!("unknown audit option {flag}"))),
        }
    }
    let root = root.ok_or_else(|| Error::invalid("audit requires --db"))?;
    Ok(offline::Action::Audit { root, options, output })
}

fn parse_archive(args: &mut Arguments, command: &str) -> Result<offline::Action> {
    let mut db = None;
    let mut archive = None;
    while args.values.peek().is_some() {
        let flag = args.text("archive option")?;
        match flag.as_str() {
            "--db" if db.is_none() => db = Some(args.path("data directory")?),
            "--archive" if archive.is_none() => archive = Some(args.path("archive file")?),
            _ => return Err(Error::invalid(format!("unexpected archive option {flag}"))),
        }
    }
    let db = db.ok_or_else(|| Error::invalid("archive command requires --db"))?;
    let archive = archive.ok_or_else(|| Error::invalid("archive command requires --archive"))?;
    if command == "backup" {
        return Ok(offline::Action::Backup { root: db, archive });
    }
    Ok(offline::Action::Restore { archive, destination: db })
}

fn parse_trace(args: &mut Arguments) -> Result<Action> {
    if !args.take_if("--db") {
        return Err(Error::invalid("trace requires --db DIR"));
    }
    let db = args.path("data directory")?;
    let key = args.text("hex key")?;
    let limit = if args.take_if("--limit") {
        args.integer("trace limit", 1, 4096)? as usize
    } else {
        100
    };
    Ok(Action::Trace { db, key, limit })
}
