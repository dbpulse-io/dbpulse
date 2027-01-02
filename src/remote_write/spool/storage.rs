//! Queue file encoding and atomic replacement on the local filesystem.
use super::wire;
use anyhow::{Result, ensure};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::Path,
};

const MAX_HEADER: usize = 2 * 1024 * 1024;
const MAGIC: &[u8] = b"DBPULSE-RW1\n";

pub(super) fn header<T: Serialize>(metadata: &T) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(metadata)?;
    ensure!(
        bytes.len() <= MAX_HEADER,
        "remote write metadata exceeds limit"
    );
    let mut prefix = MAGIC.to_vec();
    prefix.extend(u32::try_from(bytes.len())?.to_le_bytes());
    prefix.extend(crc32fast::hash(&bytes).to_le_bytes());
    prefix.extend(bytes);
    Ok(prefix)
}

pub(super) fn read_header<T: DeserializeOwned>(mut file: impl Read) -> Result<T> {
    let mut magic = [0; MAGIC.len()];
    file.read_exact(&mut magic)?;
    ensure!(magic == MAGIC, "unrecognized remote write segment");
    let mut field = [0; 4];
    file.read_exact(&mut field)?;
    let size = usize::try_from(u32::from_le_bytes(field))?;
    ensure!(size <= MAX_HEADER, "invalid remote write segment length");
    file.read_exact(&mut field)?;
    let checksum = u32::from_le_bytes(field);
    let mut bytes = vec![0; size];
    file.read_exact(&mut bytes)?;
    ensure!(
        crc32fast::hash(&bytes) == checksum,
        "corrupt remote write metadata"
    );
    Ok(serde_json::from_slice(&bytes)?)
}

pub(super) fn write_atomic(
    root: &Path,
    directory: &File,
    path: &Path,
    prefix: &[u8],
    batches: &[wire::Batch],
) -> Result<()> {
    let stage = root.join("stage");
    remove_if_present(&stage)?;
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let result = (|| -> Result<()> {
        let mut file = options.open(&stage)?;
        file.write_all(prefix)?;
        for batch in batches {
            file.write_all(&batch.body)?;
        }
        file.sync_all()?;
        drop(file);
        fs::rename(&stage, path)?;
        directory.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = remove_if_present(&stage);
    }
    result
}

pub(super) fn create_queue_directory(root: &Path) -> Result<()> {
    if root.is_dir() {
        return Ok(());
    }
    let parent = root
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    create_queue_directory(parent)?;
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(root) {
        Ok(()) => File::open(parent)?.sync_all()?,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists && root.is_dir() => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

pub(super) fn open_optional(path: &Path) -> io::Result<Option<File>> {
    match File::open(path) {
        Ok(file) => Ok(Some(file)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

pub(super) fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}
