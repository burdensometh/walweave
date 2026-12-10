use std::io::{BufReader, BufWriter};
use std::os::unix::net::UnixStream;

use walweave::recovery::Engine;
use walweave::{Error, Result};

use super::super::protocol::{
    parse, read_line, respond, respond_block, write_line, ErrorReply, Response, MAX_REQUEST, MAX_RESPONSE,
};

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
        let response = match parse(&line) {
            Ok(command @ super::super::protocol::Command::Audit { .. }) => {
                respond_block(engine, command).map_err(|error| ErrorReply(&error).to_string())
            }
            Ok(command) => respond(engine, command).map_err(|error| ErrorReply(&error).to_string()),
            Err(error) => Err(ErrorReply(&error).to_string()),
        };
        if line.capacity() > 256 * 1024 {
            line = Vec::new();
        }
        match response {
            Ok(Response::Line(text)) => {
                if text.len() > MAX_RESPONSE {
                    write_line(&mut output, "ERR limit response exceeds maximum length")?;
                } else {
                    write_line(&mut output, &text)?;
                }
            }
            Ok(Response::Block { header, lines }) => {
                write_line(&mut output, &header)?;
                for entry in lines {
                    if entry.len() > MAX_RESPONSE {
                        return Err(Error::limit("audit reply exceeds maximum length"));
                    }
                    write_line(&mut output, &entry)?;
                }
                write_line(&mut output, "OK END")?;
            }
            Err(text) => write_line(&mut output, &text)?,
        }
    }
}
