use std::io::{BufReader, BufWriter};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

use walweave::{Error, Result};

use super::super::protocol::{read_line, write_line, MAX_REQUEST, MAX_RESPONSE};

pub(super) struct Session {
    reader: BufReader<UnixStream>,
    writer: BufWriter<UnixStream>,
    frame: Vec<u8>,
}

pub(super) struct Reply {
    pub(super) line: String,
    pub(super) ok: bool,
}

impl Session {
    pub(super) fn connect(path: &Path) -> Result<Self> {
        let socket = UnixStream::connect(path)?;
        let timeout = Some(Duration::from_secs(120));
        socket.set_read_timeout(timeout)?;
        socket.set_write_timeout(timeout)?;
        Ok(Self {
            reader: BufReader::new(socket.try_clone()?),
            writer: BufWriter::new(socket),
            frame: Vec::new(),
        })
    }

    pub(super) fn exchange(&mut self, line: &str) -> Result<Reply> {
        if line.is_empty() || line.len() > MAX_REQUEST {
            return Err(Error::invalid("request line is empty or too long"));
        }
        if line.bytes().any(|byte| byte == b'\n' || byte == b'\r') {
            return Err(Error::invalid("request must fit one protocol line"));
        }
        write_line(&mut self.writer, line)?;
        if !read_line(&mut self.reader, MAX_RESPONSE, &mut self.frame)? {
            return Err(Error::Unavailable("server closed before reply; commit outcome may require inspection".into()));
        }
        let frame = if self.frame.capacity() > 256 * 1024 {
            std::mem::take(&mut self.frame)
        } else {
            self.frame.clone()
        };
        let line = String::from_utf8(frame).map_err(|_| Error::corrupt("server reply is not UTF-8"))?;
        let ok = match line.split_ascii_whitespace().next() {
            Some("OK") => true,
            Some("ERR") => false,
            _ => return Err(Error::corrupt("unrecognized server reply")),
        };
        Ok(Reply { line, ok })
    }

    /// Send a request whose reply is `header`, payload lines, then `OK END`.
    /// Returns the header and every payload line in order.
    pub(super) fn exchange_block(&mut self, line: &str) -> Result<(Reply, Vec<String>)> {
        let header = self.exchange(line)?;
        if !header.ok {
            return Ok((header, Vec::new()));
        }
        let mut lines = Vec::new();
        loop {
            let mut frame = Vec::new();
            if !read_line(&mut self.reader, MAX_RESPONSE, &mut frame)? {
                return Err(Error::Unavailable("server closed mid-block reply".into()));
            }
            let text = String::from_utf8(frame).map_err(|_| Error::corrupt("server reply is not UTF-8"))?;
            if text == "OK END" {
                return Ok((header, lines));
            }
            if let Some(rest) = text.strip_prefix("ERR ") {
                return Err(Error::corrupt(format!("audit reply failed mid-block: {rest}")));
            }
            lines.push(text);
        }
    }
}

impl Reply {
    pub(super) fn check(&self) -> Result<()> {
        if self.ok {
            return Ok(());
        }
        let entries = self.line.splitn(3, ' ').collect::<Vec<_>>();
        let description = entries.get(2).copied().unwrap_or("server rejected command").to_owned();
        let error = match entries.get(1).copied() {
            Some("invalid") => Error::Invalid(description),
            Some("corrupt") => Error::Corrupt(description),
            Some("missing") => Error::Missing(description),
            Some("conflict") => Error::Conflict(description),
            Some("busy") => Error::Busy(description),
            Some("limit") => Error::Limit(description),
            Some("io" | "unavailable") => Error::Unavailable(description),
            _ => Error::corrupt("unrecognized server error code"),
        };
        Err(error)
    }
}
