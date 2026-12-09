//! Atomic private state persistence shared by history and learning checkpoints.
use serde::Serialize;
use std::{
    fs::{self, OpenOptions},
    io::{self, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

pub(crate) fn persist_json(path: &Path, record: &impl Serialize) -> io::Result<()> {
    // Private sibling temp + atomic rename for every state transition.
    // One writer at a time per record; the sampler joins before final write.
    // serde_json::to_writer emits many tiny writes. Serialize once, before
    // opening the file, then write the complete record in one operation.
    let mut bytes = serde_json::to_vec(record)?;
    bytes.push(b'\n');
    if bytes.len() > 4 * 1024 * 1024 {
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
