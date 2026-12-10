use std::fs::File;
use std::io::{self, Read, Write};

use crate::codec::Checksum;
use crate::{Error, Result};

use super::ArchiveReport;

const MAGIC: [u8; 8] = *b"WWBAK001";
const END: [u8; 8] = *b"WWBAKEND";
const MAX_MEMBERS: usize = 500_000;
const COPY_BUFFER: usize = 64 * 1024;
const MAX_MEMBER_SIZE: u64 = 1 << 40;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Member {
    Catalog,
    Journal,
    Points,
    Run(u64),
    Segment(u64),
}

impl Member {
    pub(super) fn path(self) -> String {
        match self {
            Self::Catalog => "index/CURRENT".into(),
            Self::Journal => "journal.wal".into(),
            Self::Points => "points.wp".into(),
            Self::Run(id) => format!("index/{id:020}.sst"),
            Self::Segment(id) => format!("values/{id:020}.vlog"),
        }
    }

    fn header(self, size: u64) -> [u8; 17] {
        let (kind, id) = match self {
            Self::Catalog => (1, 0u64),
            Self::Journal => (2, 0u64),
            Self::Points => (5, 0u64),
            Self::Run(id) => (3, id),
            Self::Segment(id) => (4, id),
        };
        let mut header = [0; 17];
        header[0] = kind;
        header[1..9].copy_from_slice(&id.to_le_bytes());
        header[9..17].copy_from_slice(&size.to_le_bytes());
        header
    }

    fn from_header(header: [u8; 17]) -> Result<(Self, u64)> {
        let id = u64::from_le_bytes(header[1..9].try_into().unwrap());
        let size = u64::from_le_bytes(header[9..].try_into().unwrap());
        let member = match header[0] {
            1 if id == 0 => Self::Catalog,
            2 if id == 0 => Self::Journal,
            5 if id == 0 => Self::Points,
            3 if id > 0 => Self::Run(id),
            4 if id > 0 => Self::Segment(id),
            _ => return Err(Error::corrupt("invalid backup member identifier")),
        };
        if size > MAX_MEMBER_SIZE {
            return Err(Error::limit("backup member exceeds 1 TiB safety limit"));
        }
        Ok((member, size))
    }
}

struct Ledger {
    expected: usize,
    count: usize,
    bytes: u64,
    last: Option<Member>,
    transcript: Checksum,
}

impl Ledger {
    fn new(expected: usize) -> Result<Self> {
        if !(2..=MAX_MEMBERS).contains(&expected) {
            return Err(Error::corrupt("invalid backup member count"));
        }
        let mut transcript = Checksum::new();
        transcript.update(&(expected as u32).to_le_bytes());
        Ok(Self { expected, count: 0, bytes: 0, last: None, transcript })
    }

    fn header(&mut self, header: [u8; 17], member: Member, size: u64) -> Result<()> {
        let required = match self.count {
            0 => Some(Member::Catalog),
            1 => Some(Member::Journal),
            _ => None,
        };
        if required.is_some_and(|needed| needed != member) {
            return Err(Error::corrupt("backup lacks its leading catalog and journal"));
        }
        if self.last.is_some_and(|previous| member <= previous) {
            return Err(Error::corrupt("backup members are out of order or duplicated"));
        }
        if self.count >= self.expected {
            return Err(Error::corrupt("backup has an undeclared member"));
        }
        self.transcript.update(&header);
        self.count += 1;
        self.bytes = self.bytes.checked_add(size).ok_or_else(|| Error::limit("backup byte count overflow"))?;
        self.last = Some(member);
        Ok(())
    }

    fn checksum(&mut self, checksum: [u8; 4]) {
        self.transcript.update(&checksum);
    }

    fn report(&self) -> Result<ArchiveReport> {
        if self.count != self.expected {
            return Err(Error::corrupt("backup ended before its declared member count"));
        }
        Ok(ArchiveReport { members: self.count, payload_bytes: self.bytes })
    }
}

pub(super) struct ArchiveWriter<W> {
    destination: W,
    ledger: Ledger,
}

impl<W: Write> ArchiveWriter<W> {
    pub(super) fn new(mut destination: W, members: usize) -> Result<Self> {
        let ledger = Ledger::new(members)?;
        destination.write_all(&MAGIC)?;
        destination.write_all(&(members as u32).to_le_bytes())?;
        Ok(Self { destination, ledger })
    }

    pub(super) fn add(&mut self, member: Member, mut source: File) -> Result<()> {
        let size = source.metadata()?.len();
        let header = member.header(size);
        Member::from_header(header)?;
        self.ledger.header(header, member, size)?;
        self.destination.write_all(&header)?;
        let checksum = copy_payload(&mut source, &mut self.destination, size, "backup source")?.to_le_bytes();
        let mut extra = [0; 1];
        if source.read(&mut extra)? != 0 {
            return Err(Error::Conflict(format!("{} grew during backup", member.path())));
        }
        self.destination.write_all(&checksum)?;
        self.ledger.checksum(checksum);
        Ok(())
    }

    pub(super) fn finish(mut self) -> Result<ArchiveReport> {
        let report = self.ledger.report()?;
        self.destination.write_all(&END)?;
        self.destination.write_all(&self.ledger.transcript.finish().to_le_bytes())?;
        self.destination.flush()?;
        Ok(report)
    }
}

pub(super) struct ArchiveReader<R> {
    source: R,
    ledger: Ledger,
    pending: Option<(Member, u64)>,
}

impl<R: Read> ArchiveReader<R> {
    pub(super) fn new(mut source: R) -> Result<Self> {
        if exact::<_, 8>(&mut source, "backup header")? != MAGIC {
            return Err(Error::corrupt("backup format magic"));
        }
        let expected = u32::from_le_bytes(exact(&mut source, "backup count")?) as usize;
        Ok(Self { source, ledger: Ledger::new(expected)?, pending: None })
    }

    pub(super) fn next(&mut self) -> Result<Option<(Member, u64)>> {
        if self.pending.is_some() {
            return Err(Error::invalid("current backup member must be consumed"));
        }
        if self.ledger.count == self.ledger.expected {
            return Ok(None);
        }
        let header = exact(&mut self.source, "backup member header")?;
        let (member, size) = Member::from_header(header)?;
        self.ledger.header(header, member, size)?;
        self.pending = Some((member, size));
        Ok(self.pending)
    }

    pub(super) fn copy_current(&mut self, expected_size: u64, output: &mut impl Write) -> Result<()> {
        let (member, size) = self.pending.take().ok_or_else(|| Error::invalid("backup has no current member"))?;
        if expected_size != size {
            return Err(Error::invalid("backup copy size differs from member size"));
        }
        let checksum = copy_payload(&mut self.source, output, size, "backup member")?;
        let actual = exact(&mut self.source, "backup member checksum")?;
        if checksum.to_le_bytes() != actual {
            return Err(Error::corrupt(format!("backup member {} checksum", member.path())));
        }
        self.ledger.checksum(actual);
        Ok(())
    }

    pub(super) fn finish(mut self) -> Result<ArchiveReport> {
        if self.pending.is_some() {
            return Err(Error::corrupt("backup member was not read"));
        }
        let report = self.ledger.report()?;
        if exact::<_, 8>(&mut self.source, "backup footer")? != END {
            return Err(Error::corrupt("backup footer magic"));
        }
        let expected = exact(&mut self.source, "backup footer checksum")?;
        if self.ledger.transcript.finish().to_le_bytes() != expected {
            return Err(Error::corrupt("backup footer checksum"));
        }
        let mut extra = [0; 1];
        if self.source.read(&mut extra)? != 0 {
            return Err(Error::corrupt("backup has trailing data"));
        }
        Ok(report)
    }
}

fn exact<R: Read, const N: usize>(input: &mut R, label: &str) -> Result<[u8; N]> {
    let mut bytes = [0; N];
    read_all(input, &mut bytes, label)?;
    Ok(bytes)
}

fn read_all(input: &mut impl Read, bytes: &mut [u8], label: &str) -> Result<()> {
    match input.read_exact(bytes) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
            Err(Error::corrupt(format!("{label} is truncated")))
        }
        Err(error) => Err(error.into()),
    }
}

fn copy_payload(input: &mut impl Read, output: &mut impl Write, size: u64, label: &str) -> Result<u32> {
    let mut checksum = Checksum::new();
    let mut buffer = [0; COPY_BUFFER];
    let mut remaining = size;
    while remaining > 0 {
        let next = remaining.min(buffer.len() as u64) as usize;
        read_all(input, &mut buffer[..next], label)?;
        output.write_all(&buffer[..next])?;
        checksum.update(&buffer[..next]);
        remaining -= next as u64;
    }
    Ok(checksum.finish())
}
