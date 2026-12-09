//! Best-effort macOS host telemetry. No command subprocesses or privileged APIs.
use std::ffi::{c_char, c_void};
use std::io;
use std::time::{Duration, Instant};

type Cf = *const c_void;
#[link(name = "CoreFoundation", kind = "framework")]
unsafe extern "C" {
    fn CFStringCreateWithCString(a: Cf, s: *const c_char, encoding: u32) -> Cf;
    fn CFRelease(value: Cf);
    fn CFGetTypeID(value: Cf) -> usize;
    fn CFDictionaryGetTypeID() -> usize;
    fn CFNumberGetTypeID() -> usize;
    fn CFDictionaryGetValue(dict: Cf, key: Cf) -> Cf;
    fn CFNumberGetValue(number: Cf, kind: i32, out: *mut c_void) -> u8;
}
#[link(name = "IOKit", kind = "framework")]
unsafe extern "C" {
    fn IOServiceMatching(name: *const c_char) -> Cf;
    fn IOServiceGetMatchingService(port: u32, matching: Cf) -> u32;
    fn IORegistryEntryCreateCFProperty(entry: u32, key: Cf, allocator: Cf, options: u32) -> Cf;
    fn IOObjectRelease(object: u32) -> i32;
}
#[repr(C)]
#[derive(Default)]
struct MachTimebase {
    numer: u32,
    denom: u32,
}
unsafe extern "C" {
    fn mach_timebase_info(info: *mut MachTimebase) -> i32;
    fn mach_host_self() -> u32;
    static mach_task_self_: u32;
    fn mach_port_deallocate(task: u32, port: u32) -> i32;
}
struct OwnedCf(Cf);
impl Drop for OwnedCf {
    fn drop(&mut self) {
        unsafe { CFRelease(self.0) }
    }
}
impl OwnedCf {
    fn string(s: &std::ffi::CStr) -> Option<Self> {
        let value = unsafe { CFStringCreateWithCString(std::ptr::null(), s.as_ptr(), 0x08000100) };
        (!value.is_null()).then(|| Self(value))
    }
}
struct Gpu(u32);
impl Drop for Gpu {
    fn drop(&mut self) {
        unsafe {
            IOObjectRelease(self.0);
        }
    }
}
impl Gpu {
    fn open() -> Option<Self> {
        let matching = unsafe { IOServiceMatching(c"AGXAccelerator".as_ptr()) };
        if matching.is_null() {
            return None;
        }
        // Matching service consumes the dictionary reference.
        let service = unsafe { IOServiceGetMatchingService(0, matching) };
        (service != 0).then_some(Self(service))
    }
    fn dictionary(&self, name: &std::ffi::CStr) -> Option<OwnedCf> {
        let key = OwnedCf::string(name)?;
        let value = unsafe { IORegistryEntryCreateCFProperty(self.0, key.0, std::ptr::null(), 0) };
        if value.is_null() {
            return None;
        }
        let dict = OwnedCf(value);
        (unsafe { CFGetTypeID(dict.0) == CFDictionaryGetTypeID() }).then_some(dict)
    }

    fn sample(&self) -> Option<GpuSample> {
        let dict = self.dictionary(c"PerformanceStatistics")?;
        let pct = |key| number(&dict, key).filter(|v| *v <= 100);
        Some(GpuSample {
            busy: pct(c"Device Utilization %"),
            tiler: pct(c"Tiler Utilization %"),
            renderer: pct(c"Renderer Utilization %"),
            allocated: number(&dict, c"Alloc system memory"),
            used: number(&dict, c"In use system memory"),
        })
    }

    // Driver diagnostic hint, not a measurement of process GPU time.
    fn last_submission_pid(&self) -> Option<i32> {
        let dict = self.dictionary(c"AGCInfo")?;
        i32::try_from(number(&dict, c"fLastSubmissionPID")?)
            .ok()
            .filter(|&pid| pid > 0)
    }
}
#[derive(Default)]
struct GpuSample {
    busy: Option<u64>,
    tiler: Option<u64>,
    renderer: Option<u64>,
    allocated: Option<u64>,
    used: Option<u64>,
}

fn number(dict: &OwnedCf, key: &std::ffi::CStr) -> Option<u64> {
    let key = OwnedCf::string(key)?;
    let value = unsafe { CFDictionaryGetValue(dict.0, key.0) };
    if value.is_null() || unsafe { CFGetTypeID(value) != CFNumberGetTypeID() } {
        return None;
    }
    let mut result: i64 = 0;
    let ok = unsafe { CFNumberGetValue(value, 4, (&mut result as *mut i64).cast()) };
    if ok == 0 {
        None
    } else {
        u64::try_from(result).ok()
    }
}

fn process_name(pid: i32) -> Option<String> {
    let mut buf = [0u8; 256];
    let n = unsafe { libc::proc_name(pid, buf.as_mut_ptr().cast(), buf.len() as u32) };
    if n <= 0 {
        return None;
    }
    let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    std::str::from_utf8(&buf[..end])
        .ok()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn sysctl<T: Copy>(name: &std::ffi::CStr) -> Option<T> {
    let mut value = std::mem::MaybeUninit::<T>::uninit();
    let mut len = std::mem::size_of::<T>();
    let result = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            value.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if result == 0 && len == std::mem::size_of::<T>() {
        Some(unsafe { value.assume_init() })
    } else {
        None
    }
}
#[derive(Clone, Copy)]
struct VmMemory {
    free_bytes: u64,
    file_backed_bytes: u64,
    inactive_bytes: u64,
    swapouts: u64,
}
/// One Mach sample for all VM page counters. free_count already includes
/// speculative pages (XNU mach/vm_statistics.h); do not add them again.
fn vm_memory() -> Option<VmMemory> {
    let host = unsafe { mach_host_self() };
    let mut stats: libc::vm_statistics64 = unsafe { std::mem::zeroed() };
    let mut count = libc::HOST_VM_INFO64_COUNT;
    let result = unsafe {
        let result = libc::host_statistics64(
            host,
            libc::HOST_VM_INFO64,
            (&mut stats as *mut libc::vm_statistics64).cast(),
            &mut count,
        );
        mach_port_deallocate(mach_task_self_, host);
        result
    };
    if result != 0 || count != libc::HOST_VM_INFO64_COUNT {
        return None;
    }
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    let page_size = u64::try_from(page_size).ok().filter(|size| *size > 0)?;
    Some(VmMemory {
        free_bytes: u64::from(stats.free_count).checked_mul(page_size)?,
        file_backed_bytes: u64::from(stats.external_page_count).checked_mul(page_size)?,
        inactive_bytes: u64::from(stats.inactive_count).checked_mul(page_size)?,
        swapouts: stats.swapouts,
    })
}
pub(crate) fn physical_memory_mib() -> Option<u64> {
    sysctl::<u64>(c"hw.memsize").map(|bytes| bytes / (1024 * 1024))
}

pub fn memory_headroom() -> Option<crate::planner::MemoryHeadroom> {
    let vm = vm_memory()?;
    Some(crate::planner::MemoryHeadroom {
        free_mib: vm.free_bytes / (1024 * 1024),
        cache_proxy_mib: vm.file_backed_bytes.min(vm.inactive_bytes) / (1024 * 1024),
        swap_bytes: sysctl::<libc::xsw_usage>(c"vm.swapusage")?.xsu_used,
        swapouts: vm.swapouts,
    })
}
fn mach_ticks_to_ns(ticks: u64) -> Option<u64> {
    static TIMEBASE: std::sync::OnceLock<Option<(u32, u32)>> = std::sync::OnceLock::new();
    let (numer, denom) = (*TIMEBASE.get_or_init(|| {
        let mut info = MachTimebase::default();
        (unsafe { mach_timebase_info(&mut info) } == 0 && info.denom > 0)
            .then_some((info.numer, info.denom))
    }))?;
    Some(
        ((u128::from(ticks) * u128::from(numer)) / u128::from(denom)).min(u128::from(u64::MAX))
            as u64,
    )
}

/// Cumulative counters of the processes observed alive in one tree sample.
/// A sum can decrease when a descendant exits; it is not a job total.
#[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct SampledWork {
    pub disk_read_bytes: u64,
    pub disk_write_bytes: u64,
    pub pageins: u64,
    pub cpu_ns: Option<u64>,
}
impl SampledWork {
    fn add(&mut self, u: &libc::rusage_info_v4) {
        self.disk_read_bytes = self.disk_read_bytes.saturating_add(u.ri_diskio_bytesread);
        self.disk_write_bytes = self
            .disk_write_bytes
            .saturating_add(u.ri_diskio_byteswritten);
        self.pageins = self.pageins.saturating_add(u.ri_pageins);
        if let Some(ns) = mach_ticks_to_ns(u.ri_user_time.saturating_add(u.ri_system_time)) {
            self.cpu_ns = Some(self.cpu_ns.unwrap_or(0).saturating_add(ns));
        }
    }
    pub fn merge_max(&mut self, other: Self) {
        self.disk_read_bytes = self.disk_read_bytes.max(other.disk_read_bytes);
        self.disk_write_bytes = self.disk_write_bytes.max(other.disk_write_bytes);
        self.pageins = self.pageins.max(other.pageins);
        self.cpu_ns = self.cpu_ns.max(other.cpu_ns);
    }
}

/// A bounded observation of the live process tree rooted at the direct child.
#[derive(Default)]
pub struct TreeFootprint {
    pub root_lifetime_peak: Option<u64>,
    pub work: Option<SampledWork>,
    pub current_sum: Option<u64>,
    pub largest_lifetime_peak: Option<u64>,
    pub processes: u64,
    pub incomplete: bool,
    pub sample_us: u64,
}
fn process_usage(pid: i32) -> Option<libc::rusage_info_v4> {
    let mut usage: libc::rusage_info_v4 = unsafe { std::mem::zeroed() };
    let result = unsafe {
        libc::proc_pid_rusage(
            pid,
            libc::RUSAGE_INFO_V4,
            (&mut usage as *mut libc::rusage_info_v4).cast(),
        )
    };
    (result == 0 && usage.ri_lifetime_max_phys_footprint > 0).then_some(usage)
}
fn parent_pid(pid: i32) -> Option<i32> {
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as i32;
    let n = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size,
        )
    };
    (n == size && info.pbi_pid == pid as u32).then_some(info.pbi_ppid as i32)
}
pub fn tree_footprint(root: u32) -> TreeFootprint {
    const LIMIT: usize = 64;
    let start = std::time::Instant::now();
    let mut result = TreeFootprint::default();
    let Ok(root) = i32::try_from(root) else {
        return result;
    };
    let mut pending = [(0i32, 0i32); LIMIT];
    pending[0] = (root, 0);
    let (mut pos, mut len) = (0, 1);
    while pos < len {
        let (pid, parent) = pending[pos];
        pos += 1;
        let Some(usage) = process_usage(pid) else {
            result.incomplete = true;
            continue;
        };
        // Reject a PID whose parent changed between enumeration and sampling.
        if parent != 0 && parent_pid(pid) != Some(parent) {
            result.incomplete = true;
            continue;
        }
        if pid == root {
            result.root_lifetime_peak = Some(usage.ri_lifetime_max_phys_footprint);
        }
        result.processes += 1;
        result
            .work
            .get_or_insert_with(SampledWork::default)
            .add(&usage);
        result.current_sum = Some(
            result
                .current_sum
                .unwrap_or(0)
                .saturating_add(usage.ri_phys_footprint),
        );
        result.largest_lifetime_peak = result
            .largest_lifetime_peak
            .max(Some(usage.ri_lifetime_max_phys_footprint));
        let mut children = [0i32; LIMIT];
        let n = unsafe {
            libc::proc_listchildpids(
                pid,
                children.as_mut_ptr().cast(),
                std::mem::size_of_val(&children) as i32,
            )
        };
        if n < 0 || n as usize >= LIMIT {
            result.incomplete = true;
        }
        for &child in children.iter().take(n.max(0) as usize) {
            if child <= 0 || pending[..len].iter().any(|&(p, _)| p == child) {
                continue;
            }
            if len == LIMIT {
                result.incomplete = true;
                break;
            }
            pending[len] = (child, pid);
            len += 1;
        }
    }
    result.sample_us = start.elapsed().as_micros().min(u64::MAX as u128) as u64;
    result
}

fn cpu_ticks() -> Option<[u32; 4]> {
    let host = unsafe { mach_host_self() };
    let mut ticks = [0u32; 4];
    let mut count = 4;
    let result = unsafe {
        let result = libc::host_statistics(
            host,
            libc::HOST_CPU_LOAD_INFO,
            ticks.as_mut_ptr().cast(),
            &mut count,
        );
        mach_port_deallocate(mach_task_self_, host);
        result
    };
    (result == 0 && count == 4).then_some(ticks)
}
fn cpu_busy(previous: [u32; 4], current: [u32; 4]) -> Option<f64> {
    let delta: [u32; 4] = std::array::from_fn(|i| current[i].wrapping_sub(previous[i]));
    let total: u64 = delta.iter().map(|v| u64::from(*v)).sum();
    (total != 0).then(|| 100.0 * (total - u64::from(delta[2])) as f64 / total as f64)
}
#[derive(serde::Serialize, Clone, Copy)]
pub struct Snapshot {
    pub elapsed_ms: u128,
    pub gpu_busy_pct: Option<u64>,
    pub gpu_tiler_busy_pct: Option<u64>,
    pub gpu_renderer_busy_pct: Option<u64>,
    pub gpu_allocated_bytes: Option<u64>,
    pub gpu_in_use_bytes: Option<u64>,
    pub cpu_busy_pct: Option<f64>,
    pub memory_total_bytes: Option<u64>,
    pub memory_free_bytes: Option<u64>,
    pub memory_file_backed_bytes: Option<u64>,
    pub memory_inactive_bytes: Option<u64>,
    pub swapout_pages: Option<u64>,
    pub memory_pressure_raw: Option<u32>,
    pub swap_used_bytes: Option<u64>,
    pub sample_us: u128,
}

pub struct Sampler {
    start: Instant,
    gpu: Option<Gpu>,
    previous: Option<[u32; 4]>,
    mem: Option<u64>,
}
impl Sampler {
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
            gpu: Gpu::open(),
            previous: None,
            mem: sysctl(c"hw.memsize"),
        }
    }
    pub(crate) fn reset_cpu_baseline(&mut self) {
        self.previous = None;
    }
    pub fn sample(&mut self) -> Snapshot {
        let start = Instant::now();
        let gpu = self.gpu.as_ref().and_then(Gpu::sample).unwrap_or_default();
        let ticks = cpu_ticks();
        let cpu = self.previous.zip(ticks).and_then(|(a, b)| cpu_busy(a, b));
        self.previous = ticks;
        let vm = vm_memory();
        Snapshot {
            elapsed_ms: self.start.elapsed().as_millis(),
            gpu_busy_pct: gpu.busy,
            gpu_tiler_busy_pct: gpu.tiler,
            gpu_renderer_busy_pct: gpu.renderer,
            gpu_allocated_bytes: gpu.allocated,
            gpu_in_use_bytes: gpu.used,
            cpu_busy_pct: cpu,
            memory_total_bytes: self.mem,
            memory_free_bytes: vm.map(|m| m.free_bytes),
            memory_file_backed_bytes: vm.map(|m| m.file_backed_bytes),
            memory_inactive_bytes: vm.map(|m| m.inactive_bytes),
            swapout_pages: vm.map(|m| m.swapouts),
            memory_pressure_raw: sysctl(c"kern.memorystatus_vm_pressure_level"),
            swap_used_bytes: sysctl::<libc::xsw_usage>(c"vm.swapusage").map(|v| v.xsu_used),
            sample_us: start.elapsed().as_micros(),
        }
    }
}
pub(crate) fn memory_pressure_raw() -> Option<u32> {
    sysctl::<u32>(c"kern.memorystatus_vm_pressure_level")
}
pub fn stream(samples: u32, interval_ms: u64) -> io::Result<()> {
    use std::io::Write;
    let mut sampler = Sampler::new();
    let stdout = io::stdout();
    let mut out = stdout.lock();
    for i in 0..samples {
        let start = Instant::now();
        let sample = sampler.sample();
        let pid = sampler.gpu.as_ref().and_then(Gpu::last_submission_pid);
        let mut row = serde_json::to_value(sample)?;
        row["gpu_last_submission_pid"] = serde_json::json!(pid);
        row["gpu_last_submission_process"] = serde_json::json!(pid.and_then(process_name));
        serde_json::to_writer(&mut out, &row)?;
        writeln!(out)?;
        out.flush()?;
        if i + 1 < samples {
            std::thread::sleep(Duration::from_millis(interval_ms).saturating_sub(start.elapsed()));
        }
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cpu_delta_and_wrap() {
        assert_eq!(cpu_busy([0; 4], [10, 10, 20, 0]), Some(50.0));
        assert_eq!(cpu_busy([0; 4], [0; 4]), None);
        assert_eq!(cpu_busy([u32::MAX, 0, 0, 0], [0, 0, 1, 0]), Some(50.0));
    }
}
