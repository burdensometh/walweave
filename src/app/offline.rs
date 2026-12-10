use std::io::{self, BufWriter, Write};
use std::path::PathBuf;

use walweave::recovery::{audit_store, backup_store, render_audit, restore_store, ArchiveReport, AuditOptions, AuditOutput};
use walweave::{Error, Result};

pub(super) enum Action {
    Audit {
        root: PathBuf,
        options: AuditOptions,
        output: AuditOutput,
    },
    Backup {
        root: PathBuf,
        archive: PathBuf,
    },
    Restore {
        archive: PathBuf,
        destination: PathBuf,
    },
}

pub(super) fn run(action: Action) -> Result<()> {
    let mut output = BufWriter::new(io::stdout().lock());
    match action {
        Action::Audit { root, options, output: format } => {
            let audit = audit_store(root, options)?;
            render_audit(&audit, format, &mut output)?;
            output.flush()?;
            if audit.invalid_findings > 0 {
                return Err(Error::corrupt(format!("audit found {} integrity issue(s)", audit.invalid_findings)));
            }
        }
        Action::Backup { root, archive } => {
            archive_status(&mut output, "BACKUP", backup_store(root, archive)?)?;
        }
        Action::Restore { archive, destination } => {
            archive_status(&mut output, "RESTORE", restore_store(archive, destination)?)?;
        }
    }
    output.flush()?;
    Ok(())
}

fn archive_status(output: &mut impl Write, label: &str, status: ArchiveReport) -> io::Result<()> {
    writeln!(output, "OK {label} members={} bytes={}", status.members, status.payload_bytes)
}

