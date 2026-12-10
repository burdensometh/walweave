use std::io::{self, Write};
use std::path::Path;

use walweave::recovery::{trace_key, KeyTrace, TraceRow};
use walweave::value::Reference;
use walweave::{Result, MAX_KEY_BYTES};

use super::protocol::{append_hex, decode_hex};

pub(super) fn run(root: &Path, key: &str, limit: usize) -> Result<()> {
    let key = decode_hex(key, MAX_KEY_BYTES)?;
    let trace = trace_key(root, &key, limit)?;
    let stdout = io::stdout();
    report(&mut stdout.lock(), trace)?;
    Ok(())
}

fn report(output: &mut impl Write, trace: KeyTrace) -> io::Result<()> {
    let mut key = String::new();
    append_hex(&mut key, &trace.key);
    writeln!(output, "walweave-key-trace\t1")?;
    writeln!(output, "key\t{key}\tview-sequence\t{}", trace.sequence)?;
    if let Some(version) = trace.visible {
        writeln!(
            output,
            "visible\t{}\t{}",
            version.sequence,
            format_ref(version.reference),
        )?;
    } else {
        writeln!(output, "visible\tabsent")?;
    }
    for row in &trace.rows {
        entry(output, row)?;
    }
    writeln!(output, "omitted\t{}", trace.omitted)
}

fn entry(output: &mut impl Write, row: &TraceRow) -> io::Result<()> {
    writeln!(
        output,
        "row\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
        row.source.name(),
        row.source.id(),
        row.version,
        format_ref(row.reference),
        format_ref(row.replaced),
        u8::from(row.checkpointed),
        row.reference_state.name(),
    )
}

fn format_ref(reference: Option<Reference>) -> String {
    match reference {
        Some(reference) => format!(
            "{}:{}:{}:{:08x}",
            reference.segment,
            reference.offset,
            reference.payload_len(),
            reference.checksum,
        ),
        None => "-".to_string(),
    }
}
