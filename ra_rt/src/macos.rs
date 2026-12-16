// SPDX-License-Identifier: Apache-2.0
//! The power opt-out and Core Audio workgroups.

/// macOS: a latency-critical, user-initiated `NSProcessInfo` activity, ended when dropped. Holding it
/// keeps App Nap and timer coalescing off the process (and idle sleep away) while the engine runs.
pub struct Activity(usize);

mod objc {
    use std::ffi::c_char;
    #[link(name = "objc")]
    #[link(name = "Foundation", kind = "framework")]
    extern "C" {
        fn objc_getClass(name: *const c_char) -> usize;
        fn sel_registerName(name: *const c_char) -> usize;
        fn objc_msgSend();
        pub fn objc_autoreleasePoolPush() -> usize;
        pub fn objc_autoreleasePoolPop(pool: usize);
    }
    pub unsafe fn class(n: &std::ffi::CStr) -> usize { objc_getClass(n.as_ptr()) }
    pub unsafe fn sel(n: &std::ffi::CStr) -> usize { sel_registerName(n.as_ptr()) }
    /// objc_msgSend cast to the method's real signature (required on arm64).
    pub unsafe fn send<A, R>(obj: usize, sel: usize, a: A) -> R {
        let f: unsafe extern "C" fn(usize, usize, A) -> R = std::mem::transmute(objc_msgSend as unsafe extern "C" fn());
        f(obj, sel, a)
    }
    pub unsafe fn send2<A, B, R>(obj: usize, sel: usize, a: A, b: B) -> R {
        let f: unsafe extern "C" fn(usize, usize, A, B) -> R = std::mem::transmute(objc_msgSend as unsafe extern "C" fn());
        f(obj, sel, a, b)
    }
}

/// Begins the activity (`None` if Foundation refuses). Call off the audio thread, at engine start.
pub fn latency_critical(reason: &str) -> Option<Activity> {
    use objc::*;
    const USER_INITIATED: u64 = 0x00FF_FFFF; // NSActivityUserInitiated
    const LATENCY_CRITICAL: u64 = 0xFF_0000_0000; // NSActivityLatencyCritical
    let reason = std::ffi::CString::new(reason).ok()?;
    unsafe {
        let pool = objc_autoreleasePoolPush();
        let info: usize = send(class(c"NSProcessInfo"), sel(c"processInfo"), ());
        let why: usize = send(class(c"NSString"), sel(c"stringWithUTF8String:"), reason.as_ptr());
        let token: usize = send2(info, sel(c"beginActivityWithOptions:reason:"), USER_INITIATED | LATENCY_CRITICAL, why);
        if token != 0 { send::<(), usize>(token, sel(c"retain"), ()); } // returned autoreleased
        objc_autoreleasePoolPop(pool);
        (token != 0).then_some(Activity(token))
    }
}
impl Drop for Activity {
    fn drop(&mut self) {
        use objc::*;
        unsafe {
            let pool = objc_autoreleasePoolPush();
            let info: usize = send(class(c"NSProcessInfo"), sel(c"processInfo"), ());
            send::<usize, ()>(info, sel(c"endActivity:"), self.0);
            send::<(), ()>(self.0, sel(c"release"), ());
            objc_autoreleasePoolPop(pool);
        }
    }
}

/// macOS: the calling thread's membership of a Core Audio workgroup (`os_workgroup_join`), left when
/// dropped. Not `Send`: it has to drop on the thread that joined.
///
/// Where the workgroup comes from:
/// - A standalone host / the DAW: the device's `kAudioDevicePropertyIOThreadOSWorkgroup`
///   (`device_workgroup` below), as a JUCE or Tracktion host does with `enableAudioWorkgroup`.
/// - AU (v2 and v3): the host hands it over in `kAudioUnitProperty_RenderContextObserver` /
///   `AURenderContextObserver` (`AudioUnitRenderContext.workgroup`), per render call.
/// - CLAP: no workgroup in the API. Its answer is `clap.thread-pool`: the plugin calls
///   `clap_host_thread_pool.request_exec(n)` and the host runs `clap_plugin_thread_pool.exec(i)` on
///   its own threads, which are already in its workgroup. nih-plug doesn't expose either side.
/// - VST3: nothing; the plugin's own threads can't join the host's workgroup.
// ponytail: only the device path is wired (`device_workgroup`). The AU observer and a CLAP thread-pool
// path wait for the first plugin that runs a `Pool`; nih-plug would need a patch for either.
pub struct Joined { wg: usize, token: [u32; 10], _not_send: std::marker::PhantomData<*const ()> }

/// The workgroup and property calls: libSystem and Core Audio, or the test's model of them.
#[cfg(not(test))]
mod sys {
    #[repr(C)]
    pub struct Addr { pub selector: u32, pub scope: u32, pub element: u32 }
    #[link(name = "CoreAudio", kind = "framework")]
    extern "C" {
        // token = os_workgroup_join_token_s: u32 sig + 36 opaque bytes on 64-bit (os/workgroup_base.h).
        pub fn os_workgroup_join(wg: usize, token: *mut [u32; 10]) -> i32;
        pub fn os_workgroup_leave(wg: usize, token: *mut [u32; 10]);
        pub fn os_retain(obj: usize) -> usize;
        pub fn os_release(obj: usize);
        pub fn AudioObjectGetPropertyData(obj: u32, addr: *const Addr, qsize: u32, q: *const u8, size: *mut u32, out: *mut u8) -> i32;
    }
}
#[cfg(test)]
use tests::sys;
use sys::*;

/// Joins `wg` on this thread (share it with workers by reference or `Arc`); `None` if the join
/// fails (EINVAL: cancelled; EALREADY: already in one). `Joined` holds its own reference, so `wg`
/// may be dropped while a thread is still joined. There is no join from a raw handle: only a live
/// `Workgroup` can be joined.
pub fn join_workgroup(wg: &Workgroup) -> Option<Joined> {
    let (wg, mut token) = (wg.0, [0u32; 10]);
    (unsafe { os_workgroup_join(wg, &mut token) } == 0).then(|| {
        unsafe { os_retain(wg) };
        Joined { wg, token, _not_send: std::marker::PhantomData }
    })
}
impl Drop for Joined {
    fn drop(&mut self) {
        unsafe {
            os_workgroup_leave(self.wg, &mut self.token);
            os_release(self.wg);
        }
    }
}

/// A Core Audio workgroup (`os_workgroup_t`), released when dropped. Keep it alive while any thread
/// is joined to it (a `Joined` keeps its own reference). Holding one is what makes a join safe: a
/// bare handle could be released on another thread before the join retains it.
pub struct Workgroup(usize);
// SAFETY: os_workgroup objects are thread-safe; this owns one reference, released once.
unsafe impl Send for Workgroup {}
unsafe impl Sync for Workgroup {}
impl Workgroup {
    /// The `os_workgroup_t`, for FFI that borrows it while `self` lives. Not an owner: to keep it
    /// past `self`, `os_retain` it.
    pub fn raw(&self) -> usize { self.0 }
}
impl Drop for Workgroup {
    fn drop(&mut self) { unsafe { os_release(self.0) } }
}

/// The default output device's IO-thread workgroup, if it has one. Only meaningful while that
/// device's IO is running; with no IO the deadline isn't driven.
// ponytail: default output device only; a host picks its own device's AudioObjectID.
pub fn device_workgroup() -> Option<Workgroup> {
    let fourcc = |s: &[u8; 4]| u32::from_be_bytes(*s);
    let get = |obj: u32, sel: &[u8; 4], out: *mut u8, size: u32| {
        let addr = Addr { selector: fourcc(sel), scope: fourcc(b"glob"), element: 0 };
        let mut size = size;
        unsafe { AudioObjectGetPropertyData(obj, &addr, 0, std::ptr::null(), &mut size, out) == 0 }
    };
    let mut dev = 0u32;
    let mut wg = 0usize;
    // 1 = kAudioObjectSystemObject, 'dOut' = default output device, 'oswg' = IOThreadOSWorkgroup.
    if get(1, b"dOut", &mut dev as *mut u32 as *mut u8, 4) && dev != 0 {
        get(dev, b"oswg", &mut wg as *mut usize as *mut u8, 8); // returned retained: ours to release
    }
    (wg != 0).then(|| Workgroup(wg)) // lazily: a Workgroup(0) would release null on drop
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};

    /// A model of the workgroup calls: per handle, its references and joined threads, and checks
    /// that nothing touches a freed workgroup or frees one a thread is still in. No real workgroup.
    #[allow(non_snake_case)]
    pub(super) mod sys {
        use std::cell::Cell;
        use std::collections::HashMap;
        use std::sync::Mutex;
        #[repr(C)]
        pub struct Addr { pub selector: u32, pub scope: u32, pub element: u32 }
        #[derive(Default, Debug, PartialEq)]
        pub struct Obj { pub refs: i64, pub joined: i64, pub fail_join: bool }
        pub static OBJS: Mutex<Option<HashMap<usize, Obj>>> = Mutex::new(None);
        thread_local!(pub static DEVICE_WG: Cell<usize> = const { Cell::new(0) });

        pub fn with<R>(wg: usize, f: impl FnOnce(&mut Obj) -> R) -> R {
            let mut m = OBJS.lock().unwrap();
            let o = m.get_or_insert_with(HashMap::new).entry(wg).or_default();
            f(o)
        }
        pub unsafe fn os_workgroup_join(wg: usize, _: *mut [u32; 10]) -> i32 {
            with(wg, |o| {
                assert!(o.refs > 0, "joined a freed workgroup");
                if o.fail_join { return 22 } // EINVAL
                o.joined += 1;
                0
            })
        }
        pub unsafe fn os_workgroup_leave(wg: usize, _: *mut [u32; 10]) {
            with(wg, |o| {
                assert!(o.refs > 0 && o.joined > 0, "left a freed or unjoined workgroup");
                o.joined -= 1;
            })
        }
        pub unsafe fn os_retain(wg: usize) -> usize {
            with(wg, |o| { assert!(o.refs > 0, "retained a freed workgroup"); o.refs += 1 });
            wg
        }
        pub unsafe fn os_release(wg: usize) {
            with(wg, |o| {
                assert!(o.refs > 0, "released a freed workgroup");
                assert!(o.refs > 1 || o.joined == 0, "final release while a thread is joined");
                o.refs -= 1;
            })
        }
        /// 'dOut' is device 7; its 'oswg' is this thread's `DEVICE_WG`, returned retained.
        pub unsafe fn AudioObjectGetPropertyData(obj: u32, addr: *const Addr, _: u32, _: *const u8, _: *mut u32, out: *mut u8) -> i32 {
            match (obj, &(*addr).selector.to_be_bytes()) {
                (1, b"dOut") => *(out as *mut u32) = 7,
                (7, b"oswg") => {
                    let wg = DEVICE_WG.with(|d| d.get());
                    if wg == 0 { return -1 }
                    os_retain(wg);
                    *(out as *mut usize) = wg;
                }
                _ => return -1,
            }
            0
        }
    }

    /// A workgroup only this test uses, holding one reference the caller owns.
    fn fake(wg: usize) -> Workgroup {
        sys::with(wg, |o| *o = sys::Obj { refs: 1, ..Default::default() });
        Workgroup(wg)
    }
    fn state(wg: usize) -> (i64, i64) {
        sys::with(wg, |o| (o.refs, o.joined))
    }

    /// A worker joins, then its owner is dropped elsewhere while it is still joined: the join's
    /// own reference keeps the workgroup alive for the leave, and the books balance either way.
    #[test]
    fn a_join_outlives_the_owner_on_another_thread() {
        for owner_first in [true, false] {
            let wg = 0x1000 + owner_first as usize;
            let owner = Arc::new(fake(wg));
            let gate = Arc::new(Barrier::new(2));
            let (w, g) = (owner.clone(), gate.clone());
            let worker = std::thread::spawn(move || {
                let joined = join_workgroup(&w).expect("join");
                drop(w);
                g.wait(); // the owner thread drops the last owner now
                g.wait();
                if owner_first {
                    assert_eq!(state(wg), (1, 1), "only the join's reference left, still joined");
                }
                drop(joined);
            });
            assert_eq!(Arc::strong_count(&owner), 2);
            gate.wait();
            if owner_first {
                drop(owner);
                gate.wait();
                worker.join().unwrap();
            } else {
                gate.wait();
                worker.join().unwrap();
                assert_eq!(state(wg), (1, 0), "left, the owner's reference remains");
                drop(owner);
            }
            assert_eq!(state(wg), (0, 0));
        }
    }

    /// A refused join takes no reference and leaves nothing to undo.
    #[test]
    fn a_failed_join_leaks_nothing() {
        let wg = fake(0x2000);
        sys::with(0x2000, |o| o.fail_join = true);
        assert!(join_workgroup(&wg).is_none());
        assert_eq!(state(0x2000), (1, 0));
        drop(wg);
        assert_eq!(state(0x2000), (0, 0));
    }

    /// The bench's pattern, repeated: a preflight look, then runs where the driver and workers
    /// join (some refused, one bailing out early), then teardown. Every reference the property
    /// hands out comes back, and nothing is released while still in use.
    #[test]
    fn device_workgroup_lookups_and_runs_balance() {
        let wg = 0x3000;
        sys::with(wg, |o| *o = sys::Obj { refs: 1, ..Default::default() }); // the device's own
        sys::DEVICE_WG.with(|d| d.set(wg));
        let run = |fail_workers: bool, bail: bool| -> Option<()> {
            let dev = device_workgroup()?;
            let _driver = join_workgroup(&dev)?;
            let dev = Arc::new(dev);
            sys::with(wg, |o| o.fail_join = fail_workers);
            let workers: Vec<_> = (0..3)
                .map(|_| {
                    let dev = dev.clone();
                    std::thread::spawn(move || {
                        let joined = join_workgroup(&dev);
                        assert_eq!(joined.is_some(), !fail_workers);
                    })
                })
                .collect();
            for w in workers {
                w.join().unwrap();
            }
            sys::with(wg, |o| o.fail_join = false);
            if bail {
                return None; // an early error return drops everything held so far
            }
            Some(())
        };
        for k in 0..4 {
            assert!(device_workgroup().is_some(), "preflight");
            assert_eq!(state(wg), (1, 0));
            run(k % 2 == 1, k == 2);
            assert_eq!(state(wg), (1, 0), "run {k}");
        }
        sys::DEVICE_WG.with(|d| d.set(0));
        assert!(device_workgroup().is_none(), "no device workgroup: nothing taken");
    }
}
