use std::path::Path;
use stratum_admin::{Limits, Report};
fn print(report: Report) {
    println!(
        "catalog={} revision={} next_file_id={} sequence={} wal_records={} table_records={} excluded_entries={}",
        report.catalog_version,
        report.revision,
        report.next_file_id,
        report.last_sequence,
        report.wal_records,
        report.table_records,
        report.excluded_entries
    );
    for f in report.files {
        println!("file {} bytes={} crc32={:08x}", f.name, f.bytes, f.crc32);
    }
    if report.tails.is_empty() {
        println!("integrity: clean; all referenced bytes validated");
    }
    for tail in report.tails {
        println!(
            "TORN TAIL {} valid={} trailing={}; source unchanged. Preserve originals, recover a separate copy, inspect again; backup refused until clean.",
            tail.file, tail.valid_bytes, tail.trailing_bytes
        );
    }
}
fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let limits = Limits::default();
    let report = match args.as_slice() {
        [cmd, source] if cmd == "inspect" => stratum_admin::inspect(Path::new(source), limits)?,
        [cmd, source, destination] if cmd == "backup" => stratum_admin::backup(source, destination, limits)?,
        [cmd, source, destination] if cmd == "restore" => stratum_admin::restore(source, destination, limits)?,
        _ => return Err("usage: stratum-admin inspect DATABASE | backup DATABASE FRESH_BACKUP | restore BACKUP FRESH_DATABASE".into()),
    };
    print(report);
    Ok(())
}
fn main() {
    if let Err(error) = run() {
        eprintln!(
            "{error}\nNo source repair was performed. Preserve originals and partial output; use a fresh destination for retries. Torn tails require separate engine recovery and shutdown before backup."
        );
        std::process::exit(1);
    }
}
