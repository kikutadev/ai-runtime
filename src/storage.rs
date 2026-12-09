//! Atomic private state persistence shared by history and learning checkpoints.
use serde::Serialize;
use std::{
    fs::{self, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

pub(crate) const STATE_JSON_LIMIT: usize = 4 * 1024 * 1024;
pub(crate) const HISTORY_JSON_LIMIT: usize = 64 * 1024;

pub(crate) fn read_json<T: serde::de::DeserializeOwned>(
    source: impl Read,
    limit: usize,
) -> io::Result<T> {
    let mut bytes = Vec::new();
    source.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "state JSON too large",
        ));
    }
    Ok(serde_json::from_slice(&bytes)?)
}

pub(crate) fn persist_json(path: &Path, record: &impl Serialize, limit: usize) -> io::Result<()> {
    // Private sibling temp + atomic rename for every state transition.
    // One writer at a time per record; the sampler joins before final write.
    // serde_json::to_writer emits many tiny writes. Serialize once, before
    // opening the file, then write the complete record in one operation.
    let mut bytes = serde_json::to_vec(record)?;
    bytes.push(b'\n');
    if bytes.len() > limit {
        return Err(io::Error::other("state JSON too large"));
    }
    // A crash may leave the previous writer's temporary file. Use a
    // process/sequence-specific sibling rather than blocking future writes.
    static WRITE_SEQ: AtomicU64 = AtomicU64::new(0);
    let target = path.with_extension(format!(
        "{}.{}.pending",
        std::process::id(),
        WRITE_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let mut f = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&target)?;
    let result = (|| {
        f.write_all(&bytes)?;
        f.sync_all()?;
        fs::rename(&target, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&target);
    }
    result
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_json_read_rejects_trailing_bytes_beyond_limit() {
        let valid = b"1234";
        assert_eq!(read_json::<u32>(&valid[..], 4).unwrap(), 1234);
        assert!(read_json::<u32>(&b"1234 "[..], 4).is_err());
        assert!(read_json::<u32>(&b"123x"[..], 4).is_err());
    }
}
