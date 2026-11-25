use std::io::{BufReader, BufWriter};
use std::os::unix::net::UnixStream;

use walweave::recovery::Engine;
use walweave::{Error, Result};

use super::super::protocol::{parse, read_line, respond, write_line, ErrorReply, MAX_REQUEST, MAX_RESPONSE};

pub(super) fn handle(engine: &Engine, stream: UnixStream) -> Result<()> {
    let mut input = BufReader::new(stream.try_clone()?);
    let mut output = BufWriter::new(stream);
    let mut line = Vec::new();
    loop {
        match read_line(&mut input, MAX_REQUEST, &mut line) {
            Ok(true) => {}
            Ok(false) => return Ok(()),
            Err(Error::Io(error)) => return Err(error.into()),
            Err(error) => {
                let _ = write_line(&mut output, &ErrorReply(&error).to_string());
                return Ok(());
            }
        }
        let response = match parse(&line).and_then(|command| respond(engine, command)) {
            Ok(text) if text.len() <= MAX_RESPONSE => text,
            Ok(_) => "ERR limit response exceeds maximum length".into(),
            Err(error) => ErrorReply(&error).to_string(),
        };
        if line.capacity() > 256 * 1024 {
            line = Vec::new();
        }
        write_line(&mut output, &response)?;
    }
}
