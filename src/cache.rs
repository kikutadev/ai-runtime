//! Bounded file-page residency observations; never read or pin model bytes.
use serde::{Deserialize, Serialize};
use std::{
    fs::OpenOptions,
    io,
    os::fd::AsRawFd,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    time::Instant,
};

pub(crate) const MAX_FILES: usize = 8;
const PAGES_PER_FILE: u64 = 128;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct CacheProbe {
    pub files_requested: usize,
    pub files_observed: usize,
    pub bytes_observed: u64,
    pub pages_sampled: u64,
    pub pages_resident: u64,
    pub estimated_resident_bytes: u64,
    pub sample_us: u64,
}

impl CacheProbe {
    pub(crate) fn resident_pct(&self) -> Option<u8> {
        if self.files_requested == 0
            || self.files_requested != self.files_observed
            || self.bytes_observed == 0
            || self.pages_sampled == 0
        {
            return None;
        }
        Some(
            (u128::from(self.estimated_resident_bytes) * 100 / u128::from(self.bytes_observed))
                .min(100) as u8,
        )
    }
}

struct Mapping(*mut libc::c_void, usize);
impl Drop for Mapping {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.0, self.1);
        }
    }
}

fn observe_file(path: &Path, page: usize) -> io::Result<(u64, u64, u64)> {
    // Refuse special files and avoid blocking on a FIFO substituted concurrently.
    if !std::fs::metadata(path)?.is_file() {
        return Err(io::Error::other("not a regular file"));
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)?;
    let meta = file.metadata()?;
    let len = usize::try_from(meta.len()).map_err(io::Error::other)?;
    if !meta.is_file() || len == 0 || len > isize::MAX as usize {
        return Err(io::Error::other("invalid mapped file"));
    }
    let addr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            file.as_raw_fd(),
            0,
        )
    };
    if addr == libc::MAP_FAILED {
        return Err(io::Error::last_os_error());
    }
    let mapping = Mapping(addr, len);
    let pages = len.div_ceil(page) as u64;
    let samples = pages.min(PAGES_PER_FILE);
    let mut resident = 0;
    for i in 0..samples {
        let index = if samples == 1 {
            0
        } else {
            ((u128::from(i) * u128::from(pages - 1)) / u128::from(samples - 1)) as u64
        };
        let offset = index as usize * page;
        let mut flags: libc::c_char = 0;
        // No dereference, madvise, or read: this only queries residency.
        if unsafe { libc::mincore(mapping.0.cast::<u8>().add(offset).cast(), page, &mut flags) }
            != 0
        {
            return Err(io::Error::last_os_error());
        }
        resident += u64::from(i32::from(flags) & libc::MINCORE_INCORE != 0);
    }
    Ok((len as u64, samples, resident))
}

pub(crate) fn probe(paths: &[PathBuf]) -> CacheProbe {
    let start = Instant::now();
    let mut out = CacheProbe {
        files_requested: paths.len(),
        ..Default::default()
    };
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if page > 0 && paths.len() <= MAX_FILES {
        for path in paths {
            if let Ok((bytes, samples, resident)) = observe_file(path, page as usize) {
                out.files_observed += 1;
                out.bytes_observed = out.bytes_observed.saturating_add(bytes);
                out.pages_sampled += samples;
                out.pages_resident += resident;
                out.estimated_resident_bytes = out.estimated_resident_bytes.saturating_add(
                    (u128::from(bytes) * u128::from(resident) / u128::from(samples)) as u64,
                );
            }
        }
    }
    out.sample_us = start.elapsed().as_micros() as u64;
    out
}
