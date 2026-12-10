// SPDX-License-Identifier: Apache-2.0
//! Realtime setup for audio programs: denormal flush, thread priority per OS, memory locking, the
//! macOS power opt-out and audio workgroups, and a studio check ([`report`]).
//!
//! It only ever changes the calling thread or the calling process. It never stops, kills, freezes or
//! re-prioritizes anything else.

mod report;
pub use report::report;

/// Flushes denormals to zero on the calling thread: FZ in FPCR on aarch64, FTZ|DAZ in MXCSR on x86_64.
/// The register is per thread: call it first thing on every audio and DSP worker thread.
pub fn flush_denormals() {
    #[cfg(target_arch = "aarch64")]
    unsafe {
        let fpcr: u64;
        std::arch::asm!("mrs {}, fpcr", out(reg) fpcr);
        std::arch::asm!("msr fpcr, {}", in(reg) fpcr | 1 << 24); // FZ
    }
    #[cfg(target_arch = "x86_64")]
    unsafe {
        let mut mxcsr: u32 = 0;
        std::arch::asm!("stmxcsr [{}]", in(reg) &mut mxcsr);
        std::arch::asm!("ldmxcsr [{}]", in(reg) &(mxcsr | 1 << 15 | 1 << 6)); // FTZ | DAZ
    }
}

/// Linux SCHED_FIFO priority for an audio callback thread we own: above the kernel's IRQ threads
/// (FIFO 50), as our DAW's ALSA thread (79).
pub const CALLBACK_PRIORITY: i32 = 79;

/// Linux priority for a DSP worker helping a callback at `driver` (0 = not realtime): min(driver - 2,
/// 49), so workers never sit at or above the IRQ threads. 0 = normal, e.g. under an offline render.
pub fn worker_priority_for(driver: i32) -> i32 {
    if driver > 0 { (driver - 2).clamp(1, 49) } else { 0 }
}

/// Makes the calling thread a realtime audio callback thread. False if the OS refuses; the thread
/// then carries on unchanged.
///
/// - Linux: SCHED_FIFO at min([`CALLBACK_PRIORITY`], the rtprio limit). A thread already at realtime
///   priority 50 or more (PipeWire's callback) is left alone.
/// - macOS: the time-constraint band, computation = constraint = one block. Also join the device's
///   workgroup ([`join_workgroup`]).
/// - Windows: the MMCSS "Pro Audio" task.
#[cfg(target_os = "linux")]
pub fn promote_callback(_block: usize, _sample_rate: f64) -> bool {
    if linux::current_priority() >= 50 {
        return true;
    }
    let p = match linux::rtprio_limit() {
        _ if unsafe { linux::geteuid() } == 0 => CALLBACK_PRIORITY,
        None => CALLBACK_PRIORITY,
        Some(limit) => limit.min(CALLBACK_PRIORITY as u64) as i32,
    };
    p > 0 && linux::set_priority(p)
}

#[cfg(target_os = "macos")]
pub fn promote_callback(block: usize, sample_rate: f64) -> bool {
    #[repr(C)]
    struct Policy { period: u32, computation: u32, constraint: u32, preemptible: i32 }
    #[repr(C)]
    struct Timebase { numer: u32, denom: u32 }
    extern "C" {
        fn pthread_self() -> usize;
        fn pthread_mach_thread_np(thread: usize) -> u32; // borrowed port: no reference to give back
        fn thread_policy_set(thread: u32, flavor: u32, info: *const Policy, count: u32) -> i32;
        fn mach_timebase_info(info: *mut Timebase) -> i32;
    }
    let mut tb = Timebase { numer: 0, denom: 0 };
    unsafe { mach_timebase_info(&mut tb) };
    let ticks = (block as f64 / sample_rate * 1e9 * tb.denom as f64 / tb.numer as f64) as u32;
    let p = Policy { period: 0, computation: ticks, constraint: ticks, preemptible: 1 };
    unsafe { thread_policy_set(pthread_mach_thread_np(pthread_self()), 2 /* THREAD_TIME_CONSTRAINT_POLICY */, &p, 4) == 0 }
}

#[cfg(windows)]
pub fn promote_callback(_block: usize, _sample_rate: f64) -> bool {
    // ponytail: the MMCSS handle is never reverted; the registration ends with the thread.
    #[link(name = "avrt")]
    extern "system" {
        fn AvSetMmThreadCharacteristicsW(task: *const u16, index: *mut u32) -> isize;
    }
    let task: Vec<u16> = "Pro Audio\0".encode_utf16().collect();
    let mut index = 0;
    unsafe { AvSetMmThreadCharacteristicsW(task.as_ptr(), &mut index) != 0 }
}

/// Linux: the calling thread's SCHED_FIFO / SCHED_RR priority, 0 if it isn't realtime. Elsewhere 0.
pub fn current_priority() -> i32 {
    #[cfg(target_os = "linux")]
    return linux::current_priority();
    #[cfg(not(target_os = "linux"))]
    0
}

/// Linux: the calling thread to SCHED_FIFO at `priority`, or back to normal for 0. One syscall, no
/// allocation. A DSP worker passes `worker_priority_for(driver_priority)`, where the driver reads its
/// own [`current_priority`]; new threads inherit their creator's policy, so call it even for 0.
/// Windows workers use [`promote_callback`] (MMCSS); macOS workers join the workgroup. False there.
pub fn set_priority(priority: i32) -> bool {
    #[cfg(target_os = "linux")]
    return linux::set_priority(priority);
    #[cfg(not(target_os = "linux"))]
    {
        let _ = priority;
        false
    }
}

/// DSP worker threads to start beside the callback thread. Linux: one audio thread per physical core,
/// minus one core left for the desktop (never realtime workers on every cpu). Elsewhere: every cpu.
pub fn default_workers() -> usize {
    let all = std::thread::available_parallelism().map_or(1, |n| n.get());
    #[cfg(target_os = "linux")]
    let audio = linux::physical_cores().unwrap_or(all).saturating_sub(1);
    #[cfg(not(target_os = "linux"))]
    let audio = all;
    audio.clamp(1, all) - 1
}

#[cfg(target_os = "linux")]
pub(crate) mod linux {
    #[repr(C)]
    struct Param { prio: i32 }
    #[repr(C)]
    struct Rlimit { cur: u64, max: u64 }
    extern "C" {
        fn pthread_self() -> u64;
        fn pthread_getschedparam(t: u64, policy: *mut i32, p: *mut Param) -> i32;
        fn pthread_setschedparam(t: u64, policy: i32, p: *const Param) -> i32;
        fn getrlimit(resource: i32, r: *mut Rlimit) -> i32;
        pub fn geteuid() -> u32;
    }
    const OTHER: i32 = 0;
    const FIFO: i32 = 1;
    const RR: i32 = 2;
    pub fn set_priority(p: i32) -> bool {
        let param = Param { prio: p };
        unsafe { pthread_setschedparam(pthread_self(), if p > 0 { FIFO } else { OTHER }, &param) == 0 }
    }
    pub fn current_priority() -> i32 {
        let (mut policy, mut param) = (0, Param { prio: 0 });
        let ok = unsafe { pthread_getschedparam(pthread_self(), &mut policy, &mut param) } == 0;
        if ok && (policy == FIFO || policy == RR) { param.prio } else { 0 }
    }
    /// Soft limit; `None` = unlimited.
    fn limit(resource: i32) -> Option<u64> {
        let mut r = Rlimit { cur: 0, max: 0 };
        if unsafe { getrlimit(resource, &mut r) } != 0 {
            return Some(0);
        }
        (r.cur != u64::MAX).then_some(r.cur)
    }
    pub fn rtprio_limit() -> Option<u64> { limit(14 /* RLIMIT_RTPRIO */) }
    pub fn memlock_limit() -> Option<u64> { limit(8 /* RLIMIT_MEMLOCK */) }
    /// Distinct `thread_siblings_list`s (SMT siblings share one).
    pub fn physical_cores() -> Option<usize> {
        let mut seen = std::collections::BTreeSet::new();
        for e in std::fs::read_dir("/sys/devices/system/cpu").ok()?.flatten() {
            if let Ok(s) = std::fs::read_to_string(e.path().join("topology/thread_siblings_list")) {
                seen.insert(s);
            }
        }
        (!seen.is_empty()).then_some(seen.len())
    }
}

/// Memory pinned in RAM (`mlock` / `VirtualLock`) until dropped, so the audio path never page-faults
/// on it.
// ponytail: locks are per page and don't nest, so dropping one unlocks a page another `Locked`
// shares. Fine while locks live as long as the engine; count pages if they start coming and going.
pub struct Locked<'a> { ptr: usize, len: usize, _memory: std::marker::PhantomData<&'a ()> }

/// Locks `s` in RAM. `Err` when the OS refuses (memlock limit, Windows working set) or `s` is empty;
/// the caller can carry on unlocked.
pub fn lock_memory<T>(s: &[T]) -> std::io::Result<Locked<'_>> {
    let (ptr, len) = (s.as_ptr() as usize, std::mem::size_of_val(s));
    if len > 0 && unsafe { mem::lock(ptr, len) } {
        return Ok(Locked { ptr, len, _memory: std::marker::PhantomData });
    }
    Err(std::io::Error::last_os_error())
}

impl Drop for Locked<'_> {
    fn drop(&mut self) { unsafe { mem::unlock(self.ptr, self.len) } }
}

#[cfg(unix)]
mod mem {
    extern "C" {
        fn mlock(addr: usize, len: usize) -> i32;
        fn munlock(addr: usize, len: usize) -> i32;
    }
    pub unsafe fn lock(p: usize, n: usize) -> bool { mlock(p, n) == 0 }
    pub unsafe fn unlock(p: usize, n: usize) { munlock(p, n); }
}
#[cfg(windows)]
mod mem {
    extern "system" {
        fn VirtualLock(addr: usize, len: usize) -> i32;
        fn VirtualUnlock(addr: usize, len: usize) -> i32;
    }
    pub unsafe fn lock(p: usize, n: usize) -> bool { VirtualLock(p, n) != 0 }
    pub unsafe fn unlock(p: usize, n: usize) { VirtualUnlock(p, n); }
}

#[cfg(target_os = "macos")]
mod macos;
#[cfg(target_os = "macos")]
pub use macos::{device_workgroup, join_workgroup, latency_critical, Activity, Joined, Workgroup};

#[cfg(test)]
mod tests {
    use super::*;

    /// Promoting a thread takes no reference on its port: a callback promoted every time the
    /// device restarts must not leak one each time.
    #[cfg(target_os = "macos")]
    #[test]
    fn promoting_leaks_no_thread_port_reference() {
        extern "C" {
            static mach_task_self_: u32;
            fn pthread_self() -> usize;
            fn pthread_mach_thread_np(thread: usize) -> u32;
            fn mach_port_get_refs(task: u32, name: u32, right: u32, refs: *mut u32) -> i32;
        }
        std::thread::spawn(|| unsafe {
            let port = pthread_mach_thread_np(pthread_self());
            let refs = || {
                let mut n = 0;
                assert_eq!(mach_port_get_refs(mach_task_self_, port, 0 /* MACH_PORT_RIGHT_SEND */, &mut n), 0);
                n
            };
            let before = refs();
            for _ in 0..3 {
                assert!(promote_callback(128, 48000.0));
            }
            assert_eq!(refs(), before);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn this_thread_flushes_denormals() {
        std::thread::spawn(|| {
            flush_denormals();
            assert_eq!(std::hint::black_box(f32::MIN_POSITIVE) / 2.0, 0.0);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn workers_stay_under_the_irq_threads() {
        assert_eq!([0, 1, 20, 51, 79, 99].map(worker_priority_for), [0, 1, 18, 49, 49, 49]);
        assert!(default_workers() < std::thread::available_parallelism().unwrap().get());
    }

    #[test]
    fn memory_locks() {
        let v = vec![0u8; 1 << 16];
        assert!(lock_memory(&v).is_ok(), "mlock of 64 KiB refused");
    }

    /// Linux, skips without an rtprio limit: the callback gets realtime, a worker follows it below 50
    /// and drops back to normal.
    #[cfg(target_os = "linux")]
    #[test]
    fn realtime_threads() {
        std::thread::spawn(|| {
            if !promote_callback(128, 48_000.0) {
                return eprintln!("no rtprio limit: skipped");
            }
            let driver = current_priority();
            assert!(driver > 0 && driver <= CALLBACK_PRIORITY);
            assert!(set_priority(worker_priority_for(driver)));
            assert_eq!(current_priority(), worker_priority_for(driver));
            assert!(set_priority(0));
            assert_eq!(current_priority(), 0);
        })
        .join()
        .unwrap();
    }
}
