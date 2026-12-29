// SPDX-License-Identifier: Apache-2.0
//! Native PipeWire: `pw_stream`s processed on PipeWire's realtime data thread.
//! Duplex is two streams in one node group, so they run in the same graph cycle.
use crate::duplex::{Capture, Ring};
use crate::{Config, Runner, MAX_FRAMES};
use ::pipewire as pw;
use pw::properties::properties;
use pw::spa;
use pw::stream::{StreamBox, StreamFlags, StreamState};
use spa::param::audio::{AudioFormat, AudioInfoRaw, MAX_CHANNELS};
use spa::pod::Pod;
use std::sync::atomic::Ordering::{Relaxed, Release, SeqCst};
use std::sync::atomic::{AtomicBool, AtomicPtr};
use std::sync::{mpsc, Arc};
use std::time::Duration;

struct Handle {
    quit: pw::channel::Sender<()>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Drop for Handle {
    fn drop(&mut self) {
        let _ = self.quit.send(());
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Is there a PipeWire server to talk to?
pub(crate) fn available() -> bool {
    pw::init();
    let Ok(mainloop) = pw::main_loop::MainLoopRc::new(None) else { return false };
    let Ok(context) = pw::context::ContextRc::new(&mainloop, None) else { return false };
    context.connect_rc(None).is_ok()
}

pub(crate) fn start(cfg: &Config, runner: Runner) -> Result<Box<dyn std::any::Any>, String> {
    let c = Setup {
        name: cfg.name.clone(),
        device: cfg.device.clone(),
        input_device: cfg.input_device.clone(),
        rate: cfg.sample_rate,
        frames: cfg.frames,
        outputs: cfg.outputs as usize,
        inputs: cfg.inputs as usize,
    };
    if c.outputs > MAX_CHANNELS || c.inputs > MAX_CHANNELS {
        return Err("too many channels".into());
    }
    let (quit, quit_rx) = pw::channel::channel::<()>();
    let (ready_tx, ready_rx) = mpsc::channel::<Result<(), String>>();
    let thread = std::thread::Builder::new()
        .name(format!("{}-pw", c.name))
        .spawn(move || {
            if let Err(e) = main_loop(c, runner, quit_rx, &ready_tx) {
                let _ = ready_tx.send(Err(format!("PipeWire: {e}")));
            }
        })
        .map_err(|e| e.to_string())?;
    let handle = Handle { quit, thread: Some(thread) };
    // Ready once every stream is running on its device; a device that is not there is an error.
    for _ in 0..1 + (cfg.inputs > 0) as usize {
        ready_rx.recv_timeout(Duration::from_secs(5)).map_err(|_| "PipeWire: streams did not start".to_string())??;
    }
    Ok(Box::new(handle))
}

struct Setup {
    name: String,
    device: Option<String>,
    input_device: Option<String>,
    rate: u32,
    frames: u32,
    outputs: usize,
    inputs: usize,
}

/// The graph's position area, handed from `io_changed` (main loop) to `process` (data thread).
/// Neither side touches the other's state except through these atomics. `process` never waits;
/// `io_changed` does, for as long as `process` takes to copy one clock.
#[derive(Default)]
struct Position {
    area: AtomicPtr<spa::sys::spa_io_position>,
    /// `process` may be reading `area`.
    reading: AtomicBool,
    /// The area changed: the next clock is a new xrun baseline.
    reset: AtomicBool,
}
impl Position {
    /// Main loop, inside `io_changed`. On return `process` no longer reads the old area and never
    /// will again, so PipeWire may unmap it (it does so once `io_changed` returns).
    ///
    /// SAFETY: `area` is null, or readable until the next `replace` returns.
    unsafe fn replace(&self, area: *mut spa::sys::spa_io_position) {
        // SeqCst on `area` and `reading`, here and in `read`: either `read` sees this null, or the
        // loop below sees `reading`.
        self.area.store(std::ptr::null_mut(), SeqCst);
        while self.reading.load(SeqCst) {
            std::thread::yield_now();
        }
        // Between the areas, so a clock from the old one is never taken as the new baseline.
        self.reset.store(true, Release);
        self.area.store(area, SeqCst);
    }
    /// Data thread, wait-free: this cycle's clock, and whether the area changed since the last call.
    fn read(&self) -> (Option<spa::sys::spa_io_clock>, bool) {
        self.reading.store(true, SeqCst);
        let area = self.area.load(SeqCst);
        // SAFETY: null, or an area `replace` keeps alive while `reading` is set.
        let clock = (!area.is_null()).then(|| unsafe { std::ptr::addr_of!((*area).clock).read() });
        let reset = self.reset.swap(false, SeqCst);
        self.reading.store(false, SeqCst);
        (clock, reset)
    }
}

/// The plane to write samples to, or `None` when the buffer cannot be filled.
///
/// SAFETY: every non-null pointer from `raw` down is valid, with `n_datas` entries in `datas`.
unsafe fn plane(raw: *const pw::sys::pw_buffer) -> Option<*mut spa::sys::spa_data> {
    if raw.is_null() || (*raw).buffer.is_null() {
        return None;
    }
    let spa_buf = (*raw).buffer;
    if (*spa_buf).n_datas == 0 || (*spa_buf).datas.is_null() {
        return None;
    }
    let data = (*spa_buf).datas;
    (!(*data).data.is_null() && !(*data).chunk.is_null()).then_some(data)
}

/// Frames until the end of the `current` block, not queued yet, is heard. `None` without a graph rate.
fn latency(t: &pw::sys::pw_time, rate: u32, current: usize) -> Option<u32> {
    if t.rate.denom == 0 {
        return None;
    }
    let delay = t.delay.max(0) as u128 * t.rate.num as u128 * rate as u128 / t.rate.denom as u128;
    // PipeWire works `queued` out as a signed difference: below zero is an empty queue.
    let queued = (t.queued as i64).max(0) as u128;
    let frames = delay + t.buffered as u128 + queued + current as u128;
    Some(frames.min(u32::MAX as u128) as u32)
}

fn format_pod(rate: u32, channels: usize) -> Result<Vec<u8>, pw::Error> {
    let mut info = AudioInfoRaw::new();
    info.set_format(AudioFormat::F32LE);
    info.set_rate(rate);
    info.set_channels(channels as u32);
    let mut position = [0; MAX_CHANNELS];
    // Wider than stereo: AUX on every channel, so channel n is device channel n. A mix such as
    // FL,FR,AUX0,AUX1 makes PipeWire's channel mixer match by name against a pro-audio node
    // (AUX0..): AUX0 lands on device channel 3 and FL / FR on nothing (silent iD4 loop, 2026-12-10).
    // Against a FL,FR node AUX channels still go across by index.
    match channels {
        1 => position[0] = spa::sys::SPA_AUDIO_CHANNEL_MONO,
        2 => position[..2].copy_from_slice(&[spa::sys::SPA_AUDIO_CHANNEL_FL, spa::sys::SPA_AUDIO_CHANNEL_FR]),
        _ => position.iter_mut().take(channels).enumerate().for_each(|(i, p)| *p = spa::sys::SPA_AUDIO_CHANNEL_AUX0 + i as u32),
    }
    info.set_position(position);
    let object = spa::pod::Object {
        type_: spa::sys::SPA_TYPE_OBJECT_Format,
        id: spa::sys::SPA_PARAM_EnumFormat,
        properties: info.into(),
    };
    spa::pod::serialize::PodSerializer::serialize(
        std::io::Cursor::new(Vec::new()),
        &spa::pod::Value::Object(object),
    )
    .map(|r| r.0.into_inner())
    .map_err(|_| pw::Error::CreationFailed)
}

fn props(c: &Setup, category: &str) -> pw::properties::PropertiesBox {
    let mut p = properties! {
        *pw::keys::MEDIA_TYPE => "Audio",
        *pw::keys::MEDIA_CATEGORY => category,
        *pw::keys::MEDIA_ROLE => "Production",
        "node.latency" => format!("{}/{}", c.frames, c.rate),
        "node.rate" => format!("1/{}", c.rate),
        "node.group" => format!("{}-{}", c.name, std::process::id()),
    };
    let capture = category == "Capture";
    if let Some(d) = c.input_device.as_ref().filter(|_| capture).or(c.device.as_ref()) {
        // A named device that is missing or goes away is an error, not a quiet move to another.
        p.insert("node.dont-fallback", "true");
        match d.strip_suffix(".monitor").filter(|_| capture) {
            Some(sink) => {
                p.insert("target.object", sink);
                p.insert("stream.capture.sink", "true");
            }
            None => p.insert("target.object", d.as_str()),
        }
    }
    p
}

fn main_loop(
    c: Setup,
    runner: Runner,
    quit: pw::channel::Receiver<()>,
    ready: &mpsc::Sender<Result<(), String>>,
) -> Result<(), pw::Error> {
    pw::init();
    let mainloop = pw::main_loop::MainLoopRc::new(None)?;
    let context = pw::context::ContextRc::new(&mainloop, None)?;
    let core = context.connect_rc(None)?;
    let weak = mainloop.downgrade();
    let _quit = quit.attach(mainloop.loop_(), move |()| {
        if let Some(m) = weak.upgrade() {
            m.quit();
        }
    });
    let mut flags = StreamFlags::AUTOCONNECT | StreamFlags::MAP_BUFFERS | StreamFlags::RT_PROCESS;
    if c.device.is_some() || c.input_device.is_some() {
        flags |= StreamFlags::DONT_RECONNECT;
    }
    let shared = runner.shared.clone();
    // ponytail: input needs two quanta in the ring, so a quantum over 4 * MAX_FRAMES is an xrun
    // every cycle with silent input; raise the size if PipeWire runs that large.
    let captured = Arc::new(Ring::new(8 * MAX_FRAMES * c.inputs, c.inputs));
    // Each stream reports once: running (Streaming; Paused comes before the target is looked up)
    // or failed. After that, an error or an unlink sets `failed`.
    let watch = |what: &'static str| {
        let (ready, failed) = (ready.clone(), shared.clone());
        let mut linked = false;
        move |_: &pw::stream::Stream, new: StreamState| match new {
            StreamState::Streaming if !linked => {
                linked = true;
                let _ = ready.send(Ok(()));
            }
            StreamState::Error(e) => {
                eprintln!("ra_io: PipeWire {what} stream error: {e}");
                let _ = ready.send(Err(format!("PipeWire {what}: {e}")));
                failed.failed.store(true, Relaxed);
            }
            StreamState::Unconnected if linked => {
                eprintln!("ra_io: PipeWire {what} stream lost its device");
                failed.failed.store(true, Relaxed);
            }
            _ => {}
        }
    };

    let capture = if c.inputs > 0 { Some(StreamBox::new(&core, &c.name, props(&c, "Capture"))?) } else { None };
    let _cap_listener = match &capture {
        Some(stream) => {
            let mut state = watch("capture");
            let l = stream
                .add_local_listener_with_user_data(captured.clone())
                .state_changed(move |s, _, _, new| state(s, new))
                .process(move |stream, ring| {
                    let Some(mut buffer) = stream.dequeue_buffer() else { return };
                    let Some(data) = buffer.datas_mut().first_mut() else { return };
                    let (offset, size) = (data.chunk().offset() as usize, data.chunk().size() as usize);
                    let Some(bytes) = data.data() else { return };
                    let Some(bytes) = bytes.get(offset..offset + size) else { return };
                    ring.push(bytes.chunks_exact(4).map(|s| f32::from_le_bytes(s.try_into().unwrap())));
                })
                .register()?;
            let pod = format_pod(c.rate, c.inputs)?;
            let mut params = [Pod::from_bytes(&pod).ok_or(pw::Error::CreationFailed)?];
            stream.connect(spa::utils::Direction::Input, None, flags, &mut params)?;
            Some(l)
        }
        None => None,
    };

    let playback = StreamBox::new(&core, &c.name, props(&c, "Playback"))?;
    // `process` owns what it changes and shares only `position` with `io_changed`: the listener's
    // user data would reach both callbacks as `&mut`, on two threads at once.
    let position = Arc::new(Position::default());
    let new_position = position.clone();
    let (mut runner, mut capture_in) = (runner, Capture::new(captured));
    let mut last: Option<(u64, u64, u64)> = None; // clock position, duration, driver xrun total
    let (ch_out, rate) = (c.outputs, c.rate);
    let mut state = watch("playback");
    let _listener = playback
        .add_local_listener_with_user_data(())
        .state_changed(move |s, _, _, new| state(s, new))
        .io_changed(move |_, _, id, area, size| {
            if id == spa::sys::SPA_IO_Position {
                let ok = size as usize >= std::mem::size_of::<spa::sys::spa_io_position>();
                // SAFETY: PipeWire unmaps an area only after the io_changed that replaces it returns.
                unsafe { new_position.replace(if ok { area.cast() } else { std::ptr::null_mut() }) };
            }
        })
        .process(move |stream, _| {
            let (clock, reset) = position.read();
            if reset {
                last = None;
            }
            if let Some(k) = clock {
                if let Some((pos, dur, xrun)) = last {
                    // A cycle we were not run in, or the driver reporting its own xrun.
                    if k.position != pos + dur || k.xrun != xrun {
                        runner.shared.xruns.fetch_add(1, Relaxed);
                    }
                }
                last = Some((k.position, k.duration, k.xrun));
            }
            // SAFETY: the raw buffer is queued back before returning.
            let raw = unsafe { stream.dequeue_raw_buffer() };
            if raw.is_null() {
                runner.shared.xruns.fetch_add(1, Relaxed);
                return;
            }
            // SAFETY: `raw` is ours until it is queued, and `plane` checked every pointer used here.
            unsafe {
                let mut frames = 0;
                if let Some(data) = plane(raw) {
                    let data = &mut *data;
                    let stride = 4 * ch_out;
                    frames = data.maxsize as usize / stride;
                    if (*raw).requested > 0 {
                        frames = frames.min((*raw).requested as usize);
                    }
                    let out = std::slice::from_raw_parts_mut(data.data.cast::<f32>(), frames * ch_out);
                    if frames > 0 && capture_in.play(&mut runner, out, frames) {
                        runner.shared.xruns.fetch_add(1, Relaxed);
                    }
                    let chunk = &mut *data.chunk;
                    chunk.offset = 0;
                    chunk.stride = stride as i32;
                    chunk.size = (frames * stride) as u32;
                }
                if frames == 0 {
                    runner.shared.xruns.fetch_add(1, Relaxed); // nothing could be written
                }
                (*raw).size = frames as u64; // frames: the unit `pw_time.queued` adds up
                let mut t: pw::sys::pw_time = std::mem::zeroed();
                if pw::sys::pw_stream_get_time_n(stream.as_raw_ptr(), &mut t, std::mem::size_of_val(&t)) == 0 {
                    if let Some(l) = latency(&t, rate, frames) {
                        runner.shared.latency.store(l, Relaxed);
                    }
                }
                stream.queue_raw_buffer(raw);
            }
        })
        .register()?;
    let pod = format_pod(c.rate, c.outputs)?;
    let mut params = [Pod::from_bytes(&pod).ok_or(pw::Error::CreationFailed)?];
    playback.connect(spa::utils::Direction::Output, None, flags, &mut params)?;

    mainloop.run();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use spa::sys::{spa_buffer, spa_chunk, spa_data, spa_io_position};
    use std::mem::zeroed;
    use std::ptr::{addr_of_mut, null_mut};

    #[test]
    fn a_buffer_is_written_only_when_every_pointer_is_there() {
        // SAFETY: plain C structs, for which zero is a valid value.
        unsafe {
            let (mut sample, mut chunk) = (0f32, zeroed::<spa_chunk>());
            let mut data: spa_data = zeroed();
            let mut buf: spa_buffer = zeroed();
            let mut raw: pw::sys::pw_buffer = zeroed();
            let (data, buf, raw) = (addr_of_mut!(data), addr_of_mut!(buf), addr_of_mut!(raw));
            assert!(plane(null_mut()).is_none(), "no raw buffer");
            assert!(plane(raw).is_none(), "no spa buffer");
            (*raw).buffer = buf;
            assert!(plane(raw).is_none(), "n_datas 0, datas null");
            (*buf).n_datas = 1;
            assert!(plane(raw).is_none(), "datas null");
            (*buf).datas = data;
            assert!(plane(raw).is_none(), "data null");
            (*data).data = (addr_of_mut!(sample)).cast();
            assert!(plane(raw).is_none(), "chunk null");
            (*data).chunk = addr_of_mut!(chunk);
            assert_eq!(plane(raw), Some(data));
            (*buf).n_datas = 0;
            assert!(plane(raw).is_none(), "n_datas 0, datas set");
        }
    }

    #[test]
    fn latency_adds_every_stage_in_frames() {
        // SAFETY: a plain C struct, for which zero is a valid value.
        let mut t: pw::sys::pw_time = unsafe { zeroed() };
        assert_eq!(latency(&t, 48_000, 128), None, "no graph rate yet");
        (t.rate.num, t.rate.denom) = (1, 96_000);
        (t.delay, t.buffered, t.queued) = (512, 7, 256);
        assert_eq!(latency(&t, 48_000, 128), Some(256 + 7 + 256 + 128));
        t.delay = -512;
        assert_eq!(latency(&t, 48_000, 0), Some(7 + 256));
        t.queued = -1i64 as u64;
        assert_eq!(latency(&t, 48_000, 128), Some(7 + 128));
        t.buffered = u32::MAX as u64;
        assert_eq!(latency(&t, 48_000, 128), Some(u32::MAX));
        (t.delay, t.buffered) = (i64::MAX, u64::MAX);
        assert_eq!(latency(&t, 48_000, 128), Some(u32::MAX));
    }

    #[test]
    fn a_replaced_position_area_is_never_read_again() {
        let area = |n: u64| {
            // SAFETY: a plain C struct, for which zero is a valid value.
            let mut p: spa_io_position = unsafe { zeroed() };
            (p.clock.position, p.clock.duration) = (n, n);
            Box::into_raw(Box::new(p))
        };
        let (pos, done) = (Position::default(), AtomicBool::new(false));
        std::thread::scope(|s| {
            s.spawn(|| {
                let mut last = None;
                while !done.load(Relaxed) {
                    let (clock, reset) = pos.read();
                    if reset {
                        last = None;
                    }
                    if let Some(k) = clock {
                        assert_eq!(k.position, k.duration, "read an area after it was replaced");
                        assert_eq!(*last.get_or_insert(k.position), k.position, "new area, old baseline");
                    }
                }
            });
            let mut old: *mut spa_io_position = null_mut();
            for n in 1..20_000 {
                // Every third change clears the area, as PipeWire does when the stream loses its driver.
                let new = if n % 3 == 0 { null_mut() } else { area(n) };
                // SAFETY: `new` lives until the next `replace` has returned.
                unsafe {
                    pos.replace(new);
                    if !old.is_null() {
                        (*old).clock.position = u64::MAX; // PipeWire would unmap it here
                        drop(Box::from_raw(old));
                    }
                }
                old = new;
            }
            unsafe { pos.replace(null_mut()) };
            if !old.is_null() {
                drop(unsafe { Box::from_raw(old) });
            }
            done.store(true, Relaxed);
        });
    }
}
