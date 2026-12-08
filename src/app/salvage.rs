use std::io::{self, BufWriter, Write};

use walweave::recovery::{salvage_key, salvage_scan, SalvageEntry, SalvageReport};
use walweave::value::Reference;
use walweave::{Error, Result, MAX_KEY_BYTES};

use super::protocol::{append_hex, decode_hex};

#[derive(Clone, Copy, Default)]
pub(super) enum SalvageOutput {
    #[default]
    Text,
    Tsv,
}

impl SalvageOutput {
    pub(super) fn parse(value: &str) -> Result<Self> {
        match value {
            "text" => Ok(Self::Text),
            "tsv" => Ok(Self::Tsv),
            _ => Err(Error::invalid("salvage output must be text or tsv")),
        }
    }
}

pub(super) enum SalvageAction {
    Key {
        root: std::path::PathBuf,
        key: String,
        output: SalvageOutput,
    },
    Scan {
        root: std::path::PathBuf,
        output: SalvageOutput,
    },
}

pub(super) fn run(action: SalvageAction) -> Result<()> {
    let stdout = io::stdout();
    let mut output = BufWriter::new(stdout.lock());
    match action {
        SalvageAction::Key { root, key, output: format } => {
            let key = decode_hex(&key, MAX_KEY_BYTES)?;
            let found = salvage_key(root, &key)?;
            match format {
                SalvageOutput::Text => write_key_text(&mut output, &found.entry)?,
                SalvageOutput::Tsv => {
                    writeln!(output, "walweave-salvage\t1")?;
                    writeln!(output, "sequence\t{}", found.sequence)?;
                    write_entry_tsv(&mut output, &found.entry)?;
                }
            }
        }
        SalvageAction::Scan { root, output: format } => {
            let report = salvage_scan(root)?;
            match format {
                SalvageOutput::Text => write_scan_text(&mut output, &report)?,
                SalvageOutput::Tsv => write_scan_tsv(&mut output, &report)?,
            }
        }
    }
    output.flush()?;
    Ok(())
}

fn key_hex(entry: &SalvageEntry) -> String {
    let mut encoded = String::new();
    append_hex(&mut encoded, &entry.key);
    encoded
}

fn reference_text(reference: Option<Reference>) -> String {
    match reference {
        Some(reference) => format!(
            "{}:{}:{}:{:08x}",
            reference.segment, reference.offset, reference.size, reference.checksum
        ),
        None => "-".to_string(),
    }
}

fn write_key_text(output: &mut impl Write, entry: &SalvageEntry) -> io::Result<()> {
    writeln!(output, "walweave-salvage 1")?;
    writeln!(output, "key {}", key_hex(entry))?;
    writeln!(output, "version {}", entry.sequence)?;
    writeln!(output, "status {}", entry.status.name())?;
    writeln!(output, "reference {}", reference_text(entry.reference))?;
    if let Some(bytes) = &entry.bytes {
        let mut encoded = String::new();
        append_hex(&mut encoded, bytes);
        writeln!(output, "value {encoded}")?;
    }
    if let Some(fault) = &entry.fault {
        writeln!(output, "detail {}", fault.detail())?;
    }
    Ok(())
}

fn write_scan_text(output: &mut impl Write, report: &SalvageReport) -> io::Result<()> {
    writeln!(output, "walweave-salvage 1")?;
    writeln!(output, "sequence {}", report.sequence)?;
    for entry in &report.entries {
        let line = format!(
            "key\t{}\t{}\t{}\t{}",
            key_hex(entry),
            entry.sequence,
            entry.status.name(),
            reference_text(entry.reference),
        );
        match &entry.fault {
            Some(fault) => writeln!(output, "{line}\t{}", fault.detail())?,
            None => writeln!(output, "{line}")?,
        }
    }
    let counters = &report.counters;
    writeln!(
        output,
        "summary keys={} healthy={} deleted={} missing-file={} identity-mismatch={} unreadable={}",
        counters.keys,
        counters.healthy,
        counters.deleted,
        counters.missing_file,
        counters.identity_mismatch,
        counters.unreadable,
    )?;
    Ok(())
}

fn write_scan_tsv(output: &mut impl Write, report: &SalvageReport) -> io::Result<()> {
    writeln!(output, "walweave-salvage\t1")?;
    writeln!(output, "sequence\t{}", report.sequence)?;
    for entry in &report.entries {
        write_entry_tsv(output, entry)?;
    }
    let counters = &report.counters;
    writeln!(
        output,
        "counts\t{}\t{}\t{}\t{}\t{}\t{}",
        counters.keys,
        counters.healthy,
        counters.deleted,
        counters.missing_file,
        counters.identity_mismatch,
        counters.unreadable,
    )?;
    Ok(())
}

fn write_entry_tsv(output: &mut impl Write, entry: &SalvageEntry) -> io::Result<()> {
    let reference = match entry.reference {
        Some(reference) => reference_text(Some(reference)),
        None => "-".to_string(),
    };
    let value = match &entry.bytes {
        Some(bytes) => {
            let mut encoded = String::new();
            append_hex(&mut encoded, bytes);
            encoded
        }
        None => "-".to_string(),
    };
    let detail = entry
        .fault
        .as_ref()
        .map_or(String::new(), |fault| fault.detail().replace(['\t', '\r', '\n'], " "));
    writeln!(
        output,
        "entry\t{}\t{}\t{}\t{}\t{}\t{detail}",
        key_hex(entry),
        entry.sequence,
        entry.status.name(),
        reference,
        value,
    )?;
    Ok(())
}
