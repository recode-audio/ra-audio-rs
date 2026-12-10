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

extern "C" {
    // token = os_workgroup_join_token_s: u32 sig + 36 opaque bytes on 64-bit (os/workgroup_base.h).
    fn os_workgroup_join(wg: usize, token: *mut [u32; 10]) -> i32;
    fn os_workgroup_leave(wg: usize, token: *mut [u32; 10]);
}

/// Joins `wg` on this thread (share it with workers by reference or `Arc`); `None` if the join
/// fails (EINVAL: cancelled; EALREADY: already in one). `Joined` holds its own reference, so `wg`
/// may be dropped while a thread is still joined.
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
    pub fn raw(&self) -> usize { self.0 }
}
extern "C" {
    fn os_retain(obj: usize) -> usize;
    fn os_release(obj: usize);
}
impl Drop for Workgroup {
    fn drop(&mut self) { unsafe { os_release(self.0) } }
}

/// The default output device's IO-thread workgroup, if it has one. Only meaningful while that
/// device's IO is running; with no IO the deadline isn't driven.
// ponytail: default output device only; a host picks its own device's AudioObjectID.
pub fn device_workgroup() -> Option<Workgroup> {
    #[repr(C)]
    struct Addr { selector: u32, scope: u32, element: u32 }
    #[link(name = "CoreAudio", kind = "framework")]
    extern "C" {
        fn AudioObjectGetPropertyData(obj: u32, addr: *const Addr, qsize: u32, q: *const u8, size: *mut u32, out: *mut u8) -> i32;
    }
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
    (wg != 0).then_some(Workgroup(wg))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each `device_workgroup` call takes a reference; dropping the result gives it back.
    #[test]
    fn the_device_workgroup_is_released_on_drop() {
        let Some(held) = device_workgroup() else { return }; // no output device (CI)
        let count = || unsafe { objc::send::<(), usize>(held.raw(), objc::sel(c"retainCount"), ()) };
        let before = count();
        for _ in 0..3 {
            let again = device_workgroup().unwrap();
            assert_eq!(again.raw(), held.raw());
        }
        assert_eq!(count(), before);

        // A join holds its own reference: the workgroup outlives its `Workgroup` until the leave.
        std::thread::spawn(|| {
            let wg = device_workgroup().unwrap();
            let raw = wg.raw();
            let count = || unsafe { objc::send::<(), usize>(raw, objc::sel(c"retainCount"), ()) };
            let alone = count();
            let Some(joined) = join_workgroup(&wg) else { return }; // join refused (cancelled)
            assert_eq!(count(), alone + 1, "the join holds a reference");
            drop(wg);
            assert_eq!(count(), alone, "still alive for the leave");
            drop(joined);
        })
        .join()
        .unwrap();
    }
}
