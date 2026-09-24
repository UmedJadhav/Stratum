use crate::{Error, FileInfo, Report, Result, invalid, regular};
use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;
const HEADER: &str = "STRATUM-BACKUP 1\nprofile stratum-engine-single-v1\nproducer stratum-admin-0.1.0\nformats catalog1,2 record1 table1,2\nchecksum ieee-crc32\n";
const MAX_MANIFEST: u64 = 1 << 20;
pub(crate) struct Manifest {
    version: u64,
    revision: u64,
    next: u64,
    sequence: u64,
    files: Vec<FileInfo>,
}
impl Manifest {
    pub fn verify(&self, report: &Report) -> Result<()> {
        if self.version != report.catalog_version
            || self.revision != report.revision
            || self.next != report.next_file_id
            || self.sequence != report.last_sequence
            || self.files != report.files
        {
            return invalid("BACKUP", "manifest authority, length or checksum mismatch");
        }
        Ok(())
    }
}
pub(crate) fn publish(path: &Path, report: &Report) -> Result<()> {
    let mut payload = format!(
        "{HEADER}cut {} {} {} {}\n",
        report.catalog_version, report.revision, report.next_file_id, report.last_sequence
    );
    for file in &report.files {
        payload.push_str(&format!(
            "file {} {} {:08x}\n",
            file.name, file.bytes, file.crc32
        ));
    }
    let crc = stratum_format::crc32(payload.as_bytes());
    payload.push_str(&format!("manifest-crc {crc:08x}\n"));
    if payload.len() as u64 > MAX_MANIFEST {
        return Err(Error::Limit("manifest bytes"));
    }
    let temp = path.join("BACKUP.pending");
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temp)?;
    file.write_all(payload.as_bytes())?;
    file.sync_all()?;
    fs::hard_link(&temp, path.join("BACKUP"))?;
    fs::remove_file(temp)?;
    File::open(path)?.sync_all()?;
    Ok(())
}
fn parse_number(s: &str) -> Result<u64> {
    s.parse().map_err(|_| Error::Invalid {
        file: "BACKUP".into(),
        detail: "invalid number".into(),
    })
}
fn parse_crc(s: &str) -> Result<u32> {
    u32::from_str_radix(s, 16).map_err(|_| Error::Invalid {
        file: "BACKUP".into(),
        detail: "invalid CRC".into(),
    })
}
fn valid_name(name: &str) -> bool {
    matches!(name, "OWNER" | "CATALOG")
        || (name.len() == 24
            && name.as_bytes()[..20].iter().all(u8::is_ascii_digit)
            && (name.ends_with(".wal") || name.ends_with(".sst")))
}
pub(crate) fn read(path: &Path) -> Result<Manifest> {
    let mut file = regular(&path.join("BACKUP"))?;
    if file.metadata()?.len() > MAX_MANIFEST {
        return Err(Error::Limit("manifest bytes"));
    }
    let mut text = String::new();
    (&mut file)
        .take(MAX_MANIFEST + 1)
        .read_to_string(&mut text)?;
    if text.len() as u64 > MAX_MANIFEST {
        return Err(Error::Limit("manifest bytes"));
    }
    let Some((payload, footer)) = text.rsplit_once("manifest-crc ") else {
        return invalid("BACKUP", "missing manifest checksum");
    };
    if !footer.ends_with('\n')
        || footer.len() != 9
        || stratum_format::crc32(payload.as_bytes()) != parse_crc(footer.trim_end())?
    {
        return invalid("BACKUP", "manifest checksum mismatch");
    }
    let Some(body) = payload.strip_prefix(HEADER) else {
        return invalid(
            "BACKUP",
            "unsupported manifest version/build/profile/formats",
        );
    };
    let mut lines = body.lines();
    let cut: Vec<_> = lines
        .next()
        .unwrap_or_default()
        .split_whitespace()
        .collect();
    if cut.len() != 5 || cut[0] != "cut" {
        return invalid("BACKUP", "invalid cut");
    }
    let mut result = Manifest {
        version: parse_number(cut[1])?,
        revision: parse_number(cut[2])?,
        next: parse_number(cut[3])?,
        sequence: parse_number(cut[4])?,
        files: Vec::new(),
    };
    let mut names = BTreeSet::new();
    for line in lines {
        let fields: Vec<_> = line.split_whitespace().collect();
        if fields.len() != 4
            || fields[0] != "file"
            || !valid_name(fields[1])
            || !names.insert(fields[1])
        {
            return invalid("BACKUP", "invalid/duplicate filename or fields");
        }
        if result.files.len() == 4098 {
            return Err(Error::Limit("manifest files"));
        }
        result.files.push(FileInfo {
            name: fields[1].into(),
            bytes: parse_number(fields[2])?,
            crc32: parse_crc(fields[3])?,
        });
    }
    result.files.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(result)
}
