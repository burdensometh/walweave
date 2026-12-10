mod batch;
mod files;
mod wire;

use std::io::{self, Write};

use walweave::{Error, Result};

use super::arguments::{ClientMode, ClientSettings};
use super::protocol::{read_line, write_line, MAX_REQUEST};
use wire::{Reply, Session};

pub(super) fn run(settings: ClientSettings) -> Result<()> {
    let mut session = Session::connect(&settings.socket)?;
    match settings.mode {
        ClientMode::Audit { options, output } => audit(&mut session, options, output)?,
        ClientMode::Call(line) => {
            let reply = session.exchange(&line)?;
            println!("{}", reply.line);
            reply.check()?;
        }
        ClientMode::Pipe => pipe(&mut session)?,
        ClientMode::PutFile { key, path } => files::put(&mut session, &key, &path)?,
        ClientMode::GetFile { key, path, view, replace } => {
            files::get(&mut session, &key, &view, &path, replace)?;
        }
        ClientMode::BatchFile(path) => batch::submit(&mut session, &path)?,
    }
    Ok(())
}

fn audit(session: &mut Session, options: walweave::recovery::AuditOptions, output: walweave::recovery::AuditOutput) -> Result<()> {
    let format = match output {
        walweave::recovery::AuditOutput::Text => "text",
        walweave::recovery::AuditOutput::Tsv => "tsv",
    };
    let command = format!("AUDIT {} {format}", options.max_findings);
    let (reply, lines) = session.exchange_block(&command)?;
    reply.check()?;
    let stdout = io::stdout();
    let mut stdout = stdout.lock();
    for entry in lines {
        write_line(&mut stdout, &entry)?;
    }
    stdout.flush()?;
    Ok(())
}

fn pipe(session: &mut Session) -> Result<()> {
    let input = io::stdin();
    let output = io::stdout();
    let mut input = input.lock();
    let mut output = output.lock();
    let mut line = Vec::new();
    let mut failed = 0usize;
    while read_line(&mut input, MAX_REQUEST, &mut line)? {
        let text = std::str::from_utf8(&line).map_err(|_| Error::invalid("input is not UTF-8"))?;
        if text.trim().is_empty() {
            continue;
        }
        let Reply { line, ok } = session.exchange(text)?;
        write_line(&mut output, &line)?;
        if !ok {
            failed += 1;
        }
    }
    output.flush()?;
    if failed != 0 {
        return Err(Error::Conflict(format!("{failed} command(s) returned errors")));
    }
    Ok(())
}
