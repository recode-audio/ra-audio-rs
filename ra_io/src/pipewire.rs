// SPDX-License-Identifier: Apache-2.0
//! Native PipeWire: `pw_stream`s processed on PipeWire's realtime data thread.
//! Duplex is two streams in one node group, so they run in the same graph cycle.
use crate::{Config, Runner, MAX_FRAMES};
use ::pipewire as pw;
use pw::properties::properties;
use pw::spa;
use pw::stream::{StreamBox, StreamFlags, StreamState};
use spa::param::audio::{AudioFormat, AudioInfoRaw, MAX_CHANNELS};
use spa::pod::Pod;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize};
use std::sync::{mpsc, Arc};
use std::time::Duration;

/// Captured samples on their way to the playback callback. One writer (the capture stream's
/// process) and one reader (the playback stream's), which PipeWire may run on different threads.
struct Ring {
    buf: Box<[AtomicU32]>,
    head: AtomicUsize, // written by the writer only
    tail: AtomicUsize, // written by the reader only
    lost: AtomicBool,  // set by the writer when samples did not fit; taken by the reader
}
impl Ring {
    fn new(cap: usize) -> Self {
        Ring { buf: (0..cap).map(|_| AtomicU32::new(0)).collect(), head: 0.into(), tail: 0.into(), lost: false.into() }
    }
    /// Reader: samples waiting.
    fn len(&self) -> usize {
        self.head.load(Acquire).wrapping_sub(self.tail.load(Relaxed))
    }
    /// Writer: what does not fit is dropped and flagged, so the reader re-syncs past the gap.
    fn push(&self, mut samples: impl Iterator<Item = f32>) {
        let head = self.head.load(Relaxed);
        let free = self.buf.len() - head.wrapping_sub(self.tail.load(Acquire));
        let mut n = 0;
        for v in samples.by_ref().take(free) {
            self.buf[head.wrapping_add(n) % self.buf.len()].store(v.to_bits(), Relaxed);
            n += 1;
        }
        self.head.store(head.wrapping_add(n), Release);
        if samples.next().is_some() {
            self.lost.store(true, Release);
        }
    }
    /// Reader, once per playback cycle that takes `need` samples: keeps one spare block between
    /// capture and playback, whose order inside a graph cycle can change, so the input never slips
    /// against the output. A gap, a pile-up or lost capture re-syncs; returns true when that counts
    /// as an xrun.
    fn line_up(&self, primed: &mut bool, need: usize) -> bool {
        let lost = self.lost.swap(false, Acquire);
        let len = self.len();
        if lost {
            // Everything waiting is from before the gap: drop it and prime on what comes after.
            // An xrun only if playback was running; unprimed, nothing was played across the gap.
            self.skip(len);
            return std::mem::replace(primed, false);
        }
        if !*primed && len >= 2 * need {
            *primed = true;
            self.skip(len - 2 * need);
        } else if *primed && (len < need || len > 4 * need) {
            *primed = false;
            return true;
        }
        false
    }
    /// Reader: takes `out.len()` samples, which must be no more than `len()`.
    fn pop(&self, out: &mut [f32]) {
        let tail = self.tail.load(Relaxed);
        for (i, s) in out.iter_mut().enumerate() {
            *s = f32::from_bits(self.buf[tail.wrapping_add(i) % self.buf.len()].load(Relaxed));
        }
        self.tail.store(tail.wrapping_add(out.len()), Release);
    }
    /// Reader: drops `n` samples, no more than `len()`.
    fn skip(&self, n: usize) {
        self.tail.store(self.tail.load(Relaxed).wrapping_add(n), Release);
    }
}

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

/// Graph clock bookkeeping for the playback stream.
struct Play {
    runner: Runner,
    position: *const spa::sys::spa_io_position,
    last: Option<(u64, u64, u64)>, // clock position, duration, driver xrun total
    captured: Arc<Ring>,
    input: Vec<f32>,
    /// The ring holds a spare block, so input lines up sample-for-sample with output.
    primed: bool,
}

fn format_pod(rate: u32, channels: usize) -> Result<Vec<u8>, pw::Error> {
    let mut info = AudioInfoRaw::new();
    info.set_format(AudioFormat::F32LE);
    info.set_rate(rate);
    info.set_channels(channels as u32);
    let mut position = [0; MAX_CHANNELS];
    if channels == 1 {
        position[0] = spa::sys::SPA_AUDIO_CHANNEL_MONO;
    } else {
        for (i, p) in position.iter_mut().take(channels).enumerate() {
            *p = match i {
                0 => spa::sys::SPA_AUDIO_CHANNEL_FL,
                1 => spa::sys::SPA_AUDIO_CHANNEL_FR,
                _ => spa::sys::SPA_AUDIO_CHANNEL_AUX0 + i as u32 - 2,
            };
        }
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
    // ponytail: input needs two quanta in the ring, so a quantum over 4 * MAX_FRAMES plays silent
    // input (a full ring is an xrun, not stale input); raise the size if PipeWire runs that large.
    let captured = Arc::new(Ring::new(8 * MAX_FRAMES * c.inputs));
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
    let data = Play {
        runner,
        position: std::ptr::null(),
        last: None,
        captured,
        input: vec![0.0; MAX_FRAMES * c.inputs],
        primed: false,
    };
    let (ch_out, ch_in, rate) = (c.outputs, c.inputs, c.rate);
    let mut state = watch("playback");
    let _listener = playback
        .add_local_listener_with_user_data(data)
        .state_changed(move |s, _, _, new| state(s, new))
        .io_changed(|_, d, id, area, size| {
            if id == spa::sys::SPA_IO_Position {
                let ok = size as usize >= std::mem::size_of::<spa::sys::spa_io_position>();
                d.position = if ok { area.cast() } else { std::ptr::null() };
                d.last = None;
            }
        })
        .process(move |stream, d| {
            // SAFETY: PipeWire keeps the area mapped until the next io_changed.
            let clock = unsafe { d.position.as_ref() }.map(|p| p.clock);
            if let Some(k) = clock {
                if let Some((pos, dur, xrun)) = d.last {
                    // A cycle we were not run in, or the driver reporting its own xrun.
                    if k.position != pos + dur || k.xrun != xrun {
                        d.runner.shared.xruns.fetch_add(1, Relaxed);
                    }
                }
                d.last = Some((k.position, k.duration, k.xrun));
            }
            // SAFETY: the raw buffer is queued back before returning.
            let raw = unsafe { stream.dequeue_raw_buffer() };
            if raw.is_null() {
                d.runner.shared.xruns.fetch_add(1, Relaxed);
                return;
            }
            unsafe {
                let spa_buf = (*raw).buffer;
                let data = &mut *(*spa_buf).datas;
                if (*spa_buf).n_datas > 0 && !data.data.is_null() {
                    let stride = 4 * ch_out;
                    let mut frames = data.maxsize as usize / stride;
                    if (*raw).requested > 0 {
                        frames = frames.min((*raw).requested as usize);
                    }
                    let out = std::slice::from_raw_parts_mut(data.data.cast::<f32>(), frames * ch_out);
                    let need = frames * ch_in;
                    if ch_in > 0 && d.captured.line_up(&mut d.primed, need) {
                        d.runner.shared.xruns.fetch_add(1, Relaxed);
                    }
                    // A quantum can be larger than MAX_FRAMES: the callback gets it in blocks.
                    let (input, captured, primed) = (&mut d.input, &d.captured, d.primed);
                    d.runner.period(frames, |cb, at, n| {
                        let input = &mut input[..n * ch_in];
                        if primed {
                            captured.pop(input);
                        } else {
                            input.fill(0.0);
                        }
                        cb(input, &mut out[at * ch_out..(at + n) * ch_out]);
                    });
                    let chunk = &mut *data.chunk;
                    chunk.offset = 0;
                    chunk.stride = stride as i32;
                    chunk.size = (frames * stride) as u32;
                }
                let mut t: pw::sys::pw_time = std::mem::zeroed();
                if pw::sys::pw_stream_get_time_n(stream.as_raw_ptr(), &mut t, std::mem::size_of_val(&t)) == 0
                    && t.rate.denom != 0
                {
                    let delay = t.delay.max(0) as u64 * t.rate.num as u64 * rate as u64 / t.rate.denom as u64;
                    d.runner.shared.latency.store((delay + t.buffered) as u32, Relaxed);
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

    /// One playback cycle: plays `need` samples once primed and checks each follows the last one
    /// played, unless an xrun was counted in between. Returns whether this cycle was an xrun.
    fn cycle(ring: &Ring, primed: &mut bool, last: &mut Option<f32>, need: usize) -> bool {
        let xrun = ring.line_up(primed, need);
        if xrun {
            *last = None;
        }
        if *primed {
            let mut out = vec![0.0; need];
            ring.pop(&mut out);
            for v in out {
                if let Some(l) = *last {
                    assert_eq!(v, l + 1.0, "played across a capture gap without an xrun");
                }
                *last = Some(v);
            }
        }
        xrun
    }
    fn push(ring: &Ring, from: u32) {
        ring.push((from..from + 100).map(|i| i as f32));
    }

    /// Capture overflows before playback first primes (capture starts first): the samples before
    /// the gap must not be primed on and then played straight into the ones after it.
    #[test]
    fn overflow_while_unprimed_is_skipped() {
        let (ring, need, mut primed, mut last) = (Ring::new(400), 100, false, None);
        ring.push((0..500).map(|i| i as f32)); // 400..500 do not fit
        let mut xruns = 0;
        for k in 0..6 {
            xruns += cycle(&ring, &mut primed, &mut last, need) as u32;
            push(&ring, 1000 + 100 * k);
        }
        assert_eq!(last, Some(1399.0), "plays the audio after the gap");
        assert_eq!(xruns, 0, "nothing was playing yet");
    }

    /// A full ring drops capture while playing (an xrun), and drops again before the next cycle,
    /// while playback is unprimed: re-priming must skip that second gap too, not play across it.
    #[test]
    fn overflow_on_the_cycle_after_an_xrun_is_skipped() {
        let (ring, need, mut primed, mut last) = (Ring::new(400), 100, false, None);
        ring.push((0..200).map(|i| i as f32));
        assert!(!cycle(&ring, &mut primed, &mut last, need) && primed);
        push(&ring, 200);
        assert!(!cycle(&ring, &mut primed, &mut last, need));
        ring.push((300..700).map(|i| i as f32)); // 600..700 do not fit
        assert!(cycle(&ring, &mut primed, &mut last, need), "a gap in the capture is an xrun");
        assert!(!primed);
        ring.push((700..1200).map(|i| i as f32)); // fills and drops again
        let mut xruns = 0;
        for k in 0..6 {
            xruns += cycle(&ring, &mut primed, &mut last, need) as u32;
            push(&ring, 2000 + 100 * k);
        }
        assert_eq!(last, Some(2399.0), "plays the audio after the second gap");
        assert_eq!(xruns, 0, "one xrun, not one per cycle");
    }

    /// Writer and reader on two threads: every sample arrives once, in order.
    #[test]
    fn the_ring_carries_samples_between_threads_in_order() {
        const N: u32 = 2_000_000;
        let ring = Arc::new(Ring::new(1000));
        let w = ring.clone();
        let writer = std::thread::spawn(move || {
            let mut next = 0;
            while next < N {
                let before = w.head.load(Relaxed);
                w.push((next..N.min(next + 300)).map(|i| i as f32));
                next += (w.head.load(Relaxed) - before) as u32;
            }
        });
        let mut got = 0u32;
        let mut buf = [0f32; 257];
        while got < N {
            let n = ring.len().min(buf.len());
            ring.pop(&mut buf[..n]);
            for &v in &buf[..n] {
                assert_eq!(v, got as f32);
                got += 1;
            }
        }
        writer.join().unwrap();
        assert_eq!(ring.len(), 0);
    }
}
