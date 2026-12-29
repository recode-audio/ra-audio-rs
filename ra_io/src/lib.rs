// SPDX-License-Identifier: Apache-2.0
//! Audio I/O with one callback: PipeWire (native) and ALSA on Linux, CoreAudio output on macOS.
//!
//! ```no_run
//! let stream = ra_io::open(ra_io::Config::default(), |_input, out| out.fill(0.0)).unwrap();
//! println!("{:?}", stream.info()); // what the device actually gave us
//! ```
//! Samples are interleaved `f32`. A block's length can differ from `Config::frames` (and from block
//! to block), so size state from the slice you get. The callback must not allocate, lock or block.
//!
//! This crate sets **no thread priority and no denormal mode**. Pass `Config::on_audio_thread` for
//! that (the `ra_rt` seam). PipeWire's own data thread is already realtime; the ALSA thread is a
//! normal thread until the hook (or the process's inherited policy) says otherwise.

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[cfg(target_os = "linux")]
mod alsa;
#[cfg(target_os = "macos")]
mod coreaudio;
#[cfg(all(target_os = "linux", feature = "pipewire"))]
mod pipewire;
/// PipeWire's capture ring and playback period, platform-free so their tests run everywhere.
#[cfg(any(test, all(target_os = "linux", feature = "pipewire")))]
mod duplex;
/// Without the `pipewire` feature (distros whose libpipewire is older than 0.3.65): ALSA only.
#[cfg(all(target_os = "linux", not(feature = "pipewire")))]
mod pipewire {
    pub(crate) fn available() -> bool {
        false
    }
    pub(crate) fn start(_: &crate::Config, _: crate::Runner) -> Result<Box<dyn std::any::Any>, String> {
        Err("built without the `pipewire` feature".into())
    }
}

/// Largest block handed to the callback; longer device periods are split.
pub const MAX_FRAMES: usize = 8192;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Backend {
    /// PipeWire, falling back to ALSA, on Linux; CoreAudio on macOS.
    Auto,
    PipeWire,
    Alsa,
    CoreAudio,
}

pub struct Config {
    pub backend: Backend,
    /// ALSA PCM name (`hw:1,0`) or PipeWire node name. `None` = the system default.
    pub device: Option<String>,
    /// Capture device when it differs from `device` (loopback tests). PipeWire: a node name; a
    /// `.monitor` suffix records that sink's output. `None` = same as `device`.
    pub input_device: Option<String>,
    pub sample_rate: u32,
    /// Requested block size. `Info::frames` says what was granted.
    pub frames: u32,
    pub outputs: u32,
    /// 0 = playback only. Not on CoreAudio yet.
    pub inputs: u32,
    /// ALSA only: periods in the device buffer.
    pub periods: u32,
    pub name: String,
    /// Runs once on the audio thread before the first block: realtime priority, FTZ and so on.
    pub on_audio_thread: Option<Box<dyn FnOnce() + Send>>,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            backend: Backend::Auto,
            device: None,
            input_device: None,
            sample_rate: 48_000,
            frames: 128,
            outputs: 2,
            inputs: 0,
            // ponytail: 3, not 2: a USB interface with implicit feedback (AXE I/O, 2026-12-09) overran every period at 2.
            periods: 3,
            name: "ra_io".into(),
            on_audio_thread: None,
        }
    }
}

/// What the stream really got.
#[derive(Clone, Copy, Debug)]
pub struct Info {
    pub backend: Backend,
    pub sample_rate: u32,
    /// Size of the latest block.
    pub frames: u32,
    /// Output latency the system reports, in frames: ALSA = device buffer; PipeWire = queued frames
    /// (the latest block included) plus resampler frames plus graph delay; CoreAudio = one buffer
    /// (converter and safety offset not included). Not a loopback measurement.
    pub latency_frames: u32,
}

#[derive(Clone, Copy, Debug)]
pub struct Stats {
    pub blocks: u64,
    /// ALSA: underruns / overruns. PipeWire: missed graph cycles. CoreAudio: sample-time jumps.
    pub xruns: u64,
    /// Blocks whose callback took longer than the block lasts.
    pub late: u64,
    pub max_callback: Duration,
    /// The device went away or the server reported an error; no more audio is coming.
    pub failed: bool,
}

#[derive(Default)]
pub(crate) struct Shared {
    blocks: AtomicU64,
    xruns: AtomicU64,
    late: AtomicU64,
    max_ns: AtomicU64,
    rate: AtomicU32,
    frames: AtomicU32,
    latency: AtomicU32,
    failed: AtomicBool,
}

pub(crate) type Callback = Box<dyn FnMut(&[f32], &mut [f32]) + Send>;

/// The callback plus its bookkeeping, owned by the audio thread.
pub(crate) struct Runner {
    cb: Callback,
    start: Option<Box<dyn FnOnce() + Send>>,
    pub shared: Arc<Shared>,
    /// `Instant::now`; a test clock in the tests.
    now: fn() -> Instant,
}

impl Runner {
    /// One device period, `input` / `out` interleaved and `frames` long: the callback gets it in
    /// blocks of at most `MAX_FRAMES`.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))] // ALSA and the tests
    pub fn run(&mut self, input: &[f32], out: &mut [f32], frames: usize) {
        let (ci, co) = (input.len() / frames.max(1), out.len() / frames.max(1));
        self.period(frames, |cb, at, n| cb(&input[at * ci..(at + n) * ci], &mut out[at * co..(at + n) * co]));
    }

    /// One device period of `frames`, counted and timed once: `block(cb, at, n)` hands frames
    /// `at..at + n` (n <= `MAX_FRAMES`) to the callback, for a backend that fills its own buffers.
    pub fn period(&mut self, frames: usize, mut block: impl FnMut(&mut Callback, usize, usize)) {
        if frames == 0 {
            return;
        }
        if let Some(f) = self.start.take() {
            f();
        }
        // Timed over the whole period: a short last block has no budget of its own.
        let t = (self.now)();
        let mut at = 0;
        while at < frames {
            let n = (frames - at).min(MAX_FRAMES);
            block(&mut self.cb, at, n);
            at += n;
        }
        let ns = (self.now)().duration_since(t).as_nanos() as u64;
        let s = &self.shared;
        if ns * s.rate.load(Relaxed) as u64 > frames as u64 * 1_000_000_000 {
            s.late.fetch_add(1, Relaxed);
        }
        s.max_ns.fetch_max(ns, Relaxed);
        s.frames.store(frames as u32, Relaxed);
        s.blocks.fetch_add(1, Relaxed);
    }
}

/// A running stream. Dropping it stops the audio.
pub struct Stream {
    shared: Arc<Shared>,
    backend: Backend,
    _handle: Box<dyn std::any::Any>,
}

impl Stream {
    pub fn info(&self) -> Info {
        let s = &self.shared;
        Info {
            backend: self.backend,
            sample_rate: s.rate.load(Relaxed),
            frames: s.frames.load(Relaxed),
            latency_frames: s.latency.load(Relaxed),
        }
    }
    pub fn stats(&self) -> Stats {
        let s = &self.shared;
        Stats {
            blocks: s.blocks.load(Relaxed),
            xruns: s.xruns.load(Relaxed),
            late: s.late.load(Relaxed),
            max_callback: Duration::from_nanos(s.max_ns.load(Relaxed)),
            failed: s.failed.load(Relaxed),
        }
    }
}

/// Opens and starts a stream. Returns once audio is flowing, so `info()` is real.
pub fn open(
    mut cfg: Config,
    cb: impl FnMut(&[f32], &mut [f32]) + Send + 'static,
) -> Result<Stream, String> {
    if cfg.outputs == 0 || cfg.frames == 0 || cfg.frames as usize > MAX_FRAMES || cfg.sample_rate == 0 {
        return Err(format!("outputs, sample_rate and frames (1..={MAX_FRAMES}) must be set"));
    }
    if cfg.frames.checked_mul(cfg.periods.max(2)).is_none() {
        return Err(format!("periods {} is too many", cfg.periods));
    }
    let shared = Arc::new(Shared::default());
    shared.rate.store(cfg.sample_rate, Relaxed);
    let runner = Runner { cb: Box::new(cb), start: cfg.on_audio_thread.take(), shared: shared.clone(), now: Instant::now };

    #[cfg(target_os = "linux")]
    let (backend, handle) = match cfg.backend {
        Backend::Alsa => (Backend::Alsa, alsa::start(&cfg, runner)?),
        Backend::PipeWire => (Backend::PipeWire, pipewire::start(&cfg, runner)?),
        // ponytail: falls back only when there is no PipeWire server, which is checked before the
        // callback is handed over.
        Backend::Auto if pipewire::available() => (Backend::PipeWire, pipewire::start(&cfg, runner)?),
        Backend::Auto => (Backend::Alsa, alsa::start(&cfg, runner)?),
        Backend::CoreAudio => return Err("CoreAudio is macOS only".into()),
    };
    #[cfg(target_os = "macos")]
    let (backend, handle) = match cfg.backend {
        Backend::Auto | Backend::CoreAudio => (Backend::CoreAudio, coreaudio::start(&cfg, runner)?),
        b => return Err(format!("{b:?} is Linux only")),
    };

    let stream = Stream { shared, backend, _handle: handle };
    let t = Instant::now();
    while stream.stats().blocks == 0 {
        if stream.stats().failed || t.elapsed() > Duration::from_secs(3) {
            return Err(format!("{backend:?}: no audio callback (wrong device, or it is busy?)"));
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(stream)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    /// The test clock: per thread, moved only by `advance`.
    pub(crate) mod clock {
        use std::cell::Cell;
        use std::time::{Duration, Instant};
        thread_local!(static NS: Cell<u64> = const { Cell::new(0) });
        static BASE: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
        pub fn now() -> Instant {
            *BASE.get_or_init(Instant::now) + Duration::from_nanos(NS.with(Cell::get))
        }
        pub fn advance(ns: u64) {
            NS.with(|t| t.set(t.get() + ns));
        }
    }

    /// A runner at 48 kHz on the test clock.
    pub(crate) fn runner(cb: impl FnMut(&[f32], &mut [f32]) + Send + 'static) -> Runner {
        let shared = Arc::new(Shared { rate: AtomicU32::new(48_000), ..Default::default() });
        Runner { cb: Box::new(cb), start: None, shared, now: clock::now }
    }

    /// (blocks, frames, max ns, late)
    pub(crate) fn counts(r: &Runner) -> (u64, u32, u64, u64) {
        let s = &r.shared;
        (s.blocks.load(Relaxed), s.frames.load(Relaxed), s.max_ns.load(Relaxed), s.late.load(Relaxed))
    }

    /// 8195 frames at 48 kHz last 170.7 ms.
    pub(crate) const PERIOD_NS: u64 = (MAX_FRAMES as u64 + 3) * 1_000_000_000 / 48_000;

    #[test]
    fn long_periods_reach_the_callback_in_max_frames_blocks() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let s = seen.clone();
        let mut r = runner(move |input: &[f32], out: &mut [f32]| {
            s.lock().unwrap().push((input.len(), input[0], out.len()));
            out.fill(1.0);
            clock::advance(200_000); // over a 3-frame block's budget
        });
        let frames = MAX_FRAMES + 3;
        let input: Vec<f32> = (0..frames).map(|i| i as f32).collect(); // 1 channel in
        let mut out = vec![0.0; frames * 2]; // 2 channels out
        r.run(&input, &mut out, frames);
        assert_eq!(*seen.lock().unwrap(), [(MAX_FRAMES, 0.0, 2 * MAX_FRAMES), (3, MAX_FRAMES as f32, 6)]);
        assert!(out.iter().all(|v| *v == 1.0), "no stale samples left at the end of the period");
        assert_eq!(counts(&r), (1, frames as u32, 400_000, 0), "one on-time period, whatever its last block took");

        // The same period, over its 170.7 ms: late once, not once per block.
        let mut r = runner(|_, out: &mut [f32]| { out.fill(0.0); clock::advance(PERIOD_NS / 2 + 1) });
        r.run(&input, &mut out, frames);
        assert_eq!(counts(&r), (1, frames as u32, 2 * (PERIOD_NS / 2 + 1), 1));
    }

    #[test]
    fn absurd_periods_are_refused_not_overflowed() {
        let cfg = Config { periods: u32::MAX, ..Default::default() };
        let e = open(cfg, |_, out| out.fill(0.0)).err().expect("must refuse");
        assert!(e.contains("periods"), "{e}");
    }
}
