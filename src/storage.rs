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

// Bound the serialized buffer while encoding, not after allocating a
// potentially oversized JSON document. The newline counts toward the limit.
pub(crate) fn encode_json(record: &impl Serialize, limit: usize) -> io::Result<Vec<u8>> {
    struct Bounded {
        bytes: Vec<u8>,
        limit: usize,
    }
    impl Write for Bounded {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            if data.len() > self.limit.saturating_sub(self.bytes.len()) {
                return Err(io::Error::other("JSON too large"));
            }
            let needed = self.bytes.len() + data.len();
            if needed > self.bytes.capacity() {
                let capacity = needed
                    .max(self.bytes.capacity().saturating_mul(2))
                    .min(self.limit);
                self.bytes
                    .try_reserve_exact(capacity - self.bytes.len())
                    .map_err(io::Error::other)?;
            }
            self.bytes.extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut out = Bounded {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut out, record)?;
    out.write_all(b"\n")?;
    Ok(out.bytes)
}

pub(crate) fn persist_json(path: &Path, record: &impl Serialize, limit: usize) -> io::Result<()> {
    // Private sibling temp + atomic rename for every state transition.
    // One execution-loop owner writes each record, including its final state.
    // serde_json::to_writer emits many tiny writes. Serialize once, before
    // opening the file, then write the complete record in one operation.
    let bytes = encode_json(record, limit)?;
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
    fn bounded_encoding_stops_during_serialization() {
        use serde::ser::SerializeSeq;
        use std::cell::Cell;
        struct Many<'a>(&'a Cell<usize>);
        impl Serialize for Many<'_> {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                let mut seq = s.serialize_seq(None)?;
                for _ in 0..10000 {
                    self.0.set(self.0.get() + 1);
                    seq.serialize_element("0123456789")?;
                }
                seq.end()
            }
        }
        let calls = Cell::new(0);
        assert!(encode_json(&Many(&calls), 64).is_err());
        assert!(calls.get() < 10);
        assert_eq!(encode_json(&123, 4).unwrap(), b"123\n");
        assert!(encode_json(&123, 3).is_err());
    }
    #[test]
    fn bounded_json_read_rejects_trailing_bytes_beyond_limit() {
        let valid = b"1234";
        assert_eq!(read_json::<u32>(&valid[..], 4).unwrap(), 1234);
        assert!(read_json::<u32>(&b"1234 "[..], 4).is_err());
        assert!(read_json::<u32>(&b"123x"[..], 4).is_err());
    }
}
