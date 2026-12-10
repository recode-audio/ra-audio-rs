// SPDX-License-Identifier: Apache-2.0
//! Direct ALSA: our own thread, one period per block. Non-blocking I/O with our own waits, so stop
//! and a stalled device can never hang the thread.
use crate::{Config, Runner};
use ::alsa::pcm::{Access, Format, HwParams, IoFormat, PCM};
use ::alsa::{Direction, Error, ValueOr};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Interleaved f32 <-> the device's sample type.
trait Sample: IoFormat + Default + Copy {
    fn from_f32(v: f32) -> Self;
    fn to_f32(self) -> f32;
}
impl Sample for f32 {
    fn from_f32(v: f32) -> Self { v }
    fn to_f32(self) -> f32 { self }
}
impl Sample for i32 {
    fn from_f32(v: f32) -> Self { (v as f64 * 2_147_483_647.0) as i32 } // `as` saturates
    fn to_f32(self) -> f32 { self as f32 / 2_147_483_648.0 }
}
impl Sample for i16 {
    fn from_f32(v: f32) -> Self { (v * 32767.0) as i16 }
    fn to_f32(self) -> f32 { self as f32 / 32768.0 }
}

struct Handle {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}
impl Drop for Handle {
    fn drop(&mut self) {
        self.stop.store(true, Relaxed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

struct Dev {
    pcm: PCM,
    format: Format,
    rate: u32,
    period: usize,
    buffer: usize,
}

fn open(name: &str, dir: Direction, channels: u32, cfg: &Config) -> Result<Dev, String> {
    let e = |what: &str, err: ::alsa::Error| format!("ALSA {name}: {what}: {err}");
    let pcm = PCM::new(name, dir, true).map_err(|x| e("open", x))?;
    let (format, rate, period, buffer) = {
        let hw = HwParams::any(&pcm).map_err(|x| e("params", x))?;
        hw.set_access(Access::RWInterleaved).map_err(|x| e("access", x))?;
        let format = [Format::float(), Format::s32(), Format::s16()]
            .into_iter()
            .find(|f| hw.set_format(*f).is_ok())
            .ok_or_else(|| format!("ALSA {name}: no f32, s32 or s16 format"))?;
        hw.set_channels(channels).map_err(|x| e("channels", x))?;
        hw.set_rate(cfg.sample_rate, ValueOr::Nearest).map_err(|x| e("rate", x))?;
        hw.set_period_size_near(cfg.frames as _, ValueOr::Nearest).map_err(|x| e("period", x))?;
        hw.set_buffer_size_near((cfg.frames * cfg.periods.max(2)) as _).map_err(|x| e("buffer", x))?;
        pcm.hw_params(&hw).map_err(|x| e("apply", x))?;
        (
            format,
            hw.get_rate().map_err(|x| e("rate", x))?,
            hw.get_period_size().map_err(|x| e("period", x))? as usize,
            hw.get_buffer_size().map_err(|x| e("buffer", x))? as usize,
        )
    };
    {
        let sw = pcm.sw_params_current().map_err(|x| e("sw params", x))?;
        // Playback starts once the whole periods we prime are in; wake as soon as a period is free.
        // Capture starts on its first read, so an unlinked capture (link refused) runs too.
        let start = if dir == Direction::Capture { 1 } else { (buffer / period).max(1) * period };
        sw.set_start_threshold(start as _).map_err(|x| e("start threshold", x))?;
        sw.set_avail_min(period as _).map_err(|x| e("avail min", x))?;
        pcm.sw_params(&sw).map_err(|x| e("sw apply", x))?;
    }
    Ok(Dev { pcm, format, rate, period, buffer })
}

pub(crate) fn start(cfg: &Config, runner: Runner) -> Result<Box<dyn std::any::Any>, String> {
    let name = cfg.device.as_deref().unwrap_or("default");
    let play = open(name, Direction::Playback, cfg.outputs, cfg)?;
    let cap = match cfg.inputs {
        0 => None,
        n => Some(open(cfg.input_device.as_deref().unwrap_or(name), Direction::Capture, n, cfg)?),
    };
    if let Some(c) = &cap {
        if (c.rate, c.period, c.format) != (play.rate, play.period, play.format) {
            return Err(format!("ALSA {name}: capture and playback disagree on rate, period or format"));
        }
        // Two different devices (snd-aloop) may not be linkable; capture then starts on its first read.
        if let Err(x) = c.pcm.link(&play.pcm) {
            if cfg.input_device.is_none() {
                return Err(format!("ALSA {name}: link: {x}"));
            }
        }
    }
    runner.shared.rate.store(play.rate, Relaxed);
    runner.shared.latency.store(play.buffer as u32, Relaxed);

    let stop = Arc::new(AtomicBool::new(false));
    let (ch_out, ch_in) = (cfg.outputs as usize, cfg.inputs as usize);
    let s = stop.clone();
    let thread = std::thread::Builder::new()
        .name(format!("{}-alsa", cfg.name))
        .spawn(move || {
            let shared = runner.shared.clone();
            let r = match play.format {
                f if f == Format::float() => run::<f32>(play, cap, ch_out, ch_in, runner, &s),
                f if f == Format::s32() => run::<i32>(play, cap, ch_out, ch_in, runner, &s),
                _ => run::<i16>(play, cap, ch_out, ch_in, runner, &s),
            };
            if let Err(e) = r {
                eprintln!("ra_io: ALSA stopped: {e}");
                shared.failed.store(true, Relaxed);
            }
        })
        .map_err(|e| e.to_string())?;
    Ok(Box::new(Handle { stop, thread: Some(thread) }))
}

/// Moves exactly `len` frames, however many calls it takes; `io(done)` moves some from frame `done`.
/// Ok(false): stop was asked for. Nothing moved for `stall_ms` is an error, as is a call that moves 0.
fn xfer(
    pcm: &PCM,
    len: usize,
    stall_ms: u32,
    stop: &AtomicBool,
    mut io: impl FnMut(usize) -> Result<usize, Error>,
) -> Result<bool, Error> {
    let (mut done, mut moved) = (0, Instant::now());
    while done < len {
        if stop.load(Relaxed) {
            return Ok(false);
        }
        match io(done) {
            Ok(0) => return Err(Error::new("snd_pcm_readi/writei moved nothing", libc::EIO)),
            Ok(k) => (done, moved) = (done + k, Instant::now()),
            Err(e) if e.errno() == libc::EAGAIN => {
                pcm.wait(Some(50))?;
                // Timed from the last progress, so a device that polls ready and still says EAGAIN stalls too.
                if moved.elapsed() >= Duration::from_millis(stall_ms as u64) {
                    return Err(Error::new("snd_pcm_wait: device stalled", libc::EIO));
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(true)
}

/// Resumes a suspended pcm (ESTRPIPE). `snd_pcm_recover` would wait for that with no way out.
/// Ok(false): stop was asked for. Still suspended after `stall_ms` is an error.
fn resume(stall_ms: u32, stop: &AtomicBool, mut try_resume: impl FnMut() -> Result<(), Error>) -> Result<bool, Error> {
    let t = Instant::now();
    loop {
        if stop.load(Relaxed) {
            return Ok(false);
        }
        match try_resume() {
            Err(e) if e.errno() == libc::EAGAIN => {
                if t.elapsed() >= Duration::from_millis(stall_ms as u64) {
                    return Err(Error::new("snd_pcm_resume: device stayed suspended", libc::EIO));
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            _ => return Ok(true), // resumed, or can't be: the prepare that follows restarts it
        }
    }
}

fn run<T: Sample>(
    play: Dev,
    cap: Option<Dev>,
    ch_out: usize,
    ch_in: usize,
    mut runner: Runner,
    stop: &AtomicBool,
) -> Result<(), Error> {
    let n = play.period;
    let stall_ms = (4000 * n as u64 / play.rate.max(1) as u64).max(1000) as u32;
    let mut out = vec![0.0f32; n * ch_out];
    let mut input = vec![0.0f32; n * ch_in];
    let mut dev_out = vec![T::default(); n * ch_out];
    let mut dev_in = vec![T::default(); n * ch_in];
    let silence = vec![T::default(); n * ch_out];
    let wio = play.pcm.io_checked::<T>()?;
    let rio = match &cap {
        Some(c) => Some(c.pcm.io_checked::<T>()?),
        None => None,
    };

    let write = |buf: &[T]| xfer(&play.pcm, n, stall_ms, stop, |d| wio.writei(&buf[d * ch_out..]));
    // Fill the buffer with silence; the start threshold then starts the device (and a linked capture).
    let prime = || -> Result<bool, Error> {
        for _ in 0..play.buffer / n {
            if !write(&silence)? {
                return Ok(false);
            }
        }
        Ok(true)
    };
    let mut running = prime()?;

    while running {
        // Err carries whether capture (true) or playback failed, so the right one is recovered.
        let step = (|| -> Result<bool, (bool, Error)> {
            if let (Some(rio), Some(c)) = (&rio, &cap) {
                let read = |d: usize| rio.readi(&mut dev_in[d * ch_in..]);
                if !xfer(&c.pcm, n, stall_ms, stop, read).map_err(|e| (true, e))? {
                    return Ok(false);
                }
                for (d, s) in input.iter_mut().zip(&dev_in) {
                    *d = s.to_f32();
                }
            }
            runner.run(&input, &mut out, n);
            for (d, s) in dev_out.iter_mut().zip(&out) {
                *d = T::from_f32(s.clamp(-1.0, 1.0));
            }
            write(&dev_out).map_err(|e| (false, e))
        })();
        running = match step {
            Ok(go) => go,
            Err((from_cap, e)) => {
                if matches!(e.errno(), libc::EPIPE | libc::ESTRPIPE) {
                    runner.shared.xruns.fetch_add(1, Relaxed);
                }
                let failed = match (&cap, from_cap) {
                    (Some(c), true) => &c.pcm,
                    _ => &play.pcm,
                };
                if e.errno() == libc::ESTRPIPE {
                    if !resume(stall_ms, stop, || failed.resume())? {
                        break;
                    }
                } else {
                    failed.try_recover(e, true)?; // device gone or stalled: give up
                }
                // Restart both from a clean, primed state (dropping one of a linked pair drops both).
                play.pcm.drop()?;
                if let Some(c) = &cap {
                    c.pcm.drop()?;
                    c.pcm.prepare()?;
                }
                play.pcm.prepare()?;
                prime()?
            }
        };
    }
    if let Some(c) = &cap {
        c.pcm.drop()?;
    }
    play.pcm.drop()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> Config {
        Config { frames: 256, periods: 3, inputs: 2, ..Config::default() }
    }
    fn env(var: &str) -> Option<String> {
        let v = std::env::var(var).ok();
        if v.is_none() {
            eprintln!("{var} not set: skipped");
        }
        v
    }

    /// Hardware: RA_IO_TEST_CAPTURE names a bare hw: capture PCM nothing else holds (hw:2,0; a plug:
    /// PCM starts capture itself and proves nothing). Not linked to anything, it starts on its first read.
    #[test]
    fn an_unlinked_capture_starts_on_its_first_read() {
        let Some(name) = env("RA_IO_TEST_CAPTURE") else { return };
        let c = open(&name, Direction::Capture, 2, &cfg()).unwrap();
        let io = c.pcm.io_bytes();
        let mut buf = vec![0u8; c.pcm.frames_to_bytes(c.period as _) as usize];
        let fb = buf.len() / c.period;
        let t = Instant::now();
        let read = xfer(&c.pcm, c.period, 2000, &AtomicBool::new(false), |d| io.readi(&mut buf[d * fb..]));
        assert!(read.unwrap(), "stopped");
        assert!(t.elapsed() < Duration::from_millis(500), "{:?}", t.elapsed());
    }

    /// Hardware: RA_IO_TEST_PLAYBACK names a playback PCM nothing else holds (plughw:1,0). Started
    /// on silence and then paused, it takes no frames and never wakes us: a device that will not move
    /// is an error at once (writei moves 0), and one that keeps saying "again" (a stalled USB device)
    /// is an error after the stall time, while stop still gets out at once. Plays nothing.
    #[test]
    fn a_stalled_device_hangs_neither_stop_nor_the_thread() {
        let Some(name) = env("RA_IO_TEST_PLAYBACK") else { return };
        let p = open(&name, Direction::Playback, 2, &cfg()).unwrap();
        let io = p.pcm.io_bytes();
        let buf = vec![0u8; p.pcm.frames_to_bytes(p.buffer as _) as usize];
        let fb = buf.len() / p.buffer;
        let stop = AtomicBool::new(false);
        let fill = p.buffer / p.period * p.period;
        assert!(xfer(&p.pcm, fill, 300, &stop, |d| io.writei(&buf[d * fb..fill * fb])).unwrap()); // starts
        p.pcm.pause(true).unwrap();
        assert!(xfer(&p.pcm, p.period, 300, &stop, |d| io.writei(&buf[d * fb..])).is_err());

        let again = |_| Err(Error::new("test", libc::EAGAIN));
        let t = Instant::now();
        let r = xfer(&p.pcm, p.period, 300, &stop, again);
        let took = t.elapsed();
        assert!(r.is_err() && took >= Duration::from_millis(300) && took < Duration::from_secs(1), "{took:?}");

        let t = Instant::now();
        let r = std::thread::scope(|s| {
            s.spawn(|| {
                std::thread::sleep(Duration::from_millis(100));
                stop.store(true, Relaxed);
            });
            xfer(&p.pcm, p.period, 60_000, &stop, again)
        });
        assert!(!r.unwrap() && t.elapsed() < Duration::from_millis(500), "{:?}", t.elapsed());

        // Prepared and empty, the device polls ready at once; EAGAIN on every call is still a stall.
        p.pcm.drop().unwrap();
        p.pcm.prepare().unwrap();
        stop.store(false, Relaxed);
        let (r, took) = std::thread::scope(|s| {
            s.spawn(|| {
                std::thread::sleep(Duration::from_millis(1500)); // ends a spin that never stalls
                stop.store(true, Relaxed);
            });
            let t = Instant::now();
            (xfer(&p.pcm, p.period, 300, &stop, again), t.elapsed())
        });
        assert!(r.is_err() && took < Duration::from_secs(1), "{r:?} {took:?}");
    }

    /// A device that stays suspended neither hangs stop nor resumes forever.
    #[test]
    fn a_suspended_device_gives_up_or_stops() {
        let stop = AtomicBool::new(false);
        let again = || Err(Error::new("test", libc::EAGAIN));
        let t = Instant::now();
        assert!(resume(300, &stop, again).is_err() && t.elapsed() < Duration::from_secs(1));
        assert!(resume(300, &stop, || Ok(())).unwrap());
        stop.store(true, Relaxed);
        assert!(!resume(60_000, &stop, again).unwrap());
    }

    /// Hardware, both variables: a callback that stalls far past the buffer overruns capture and
    /// underruns playback; the stream counts it, restarts and keeps going.
    #[test]
    fn an_overrun_is_counted_and_recovered() {
        let (Some(play), Some(cap)) = (env("RA_IO_TEST_PLAYBACK"), env("RA_IO_TEST_CAPTURE")) else { return };
        let c = Config { backend: crate::Backend::Alsa, device: Some(play), input_device: Some(cap), ..cfg() };
        let mut once = true;
        let s = crate::open(c, move |_, out| {
            out.fill(0.0);
            if std::mem::take(&mut once) {
                std::thread::sleep(Duration::from_millis(300));
            }
        })
        .unwrap();
        std::thread::sleep(Duration::from_millis(800));
        let st = s.stats();
        assert!(st.xruns >= 1 && !st.failed && st.blocks > 50, "{st:?}");
        let t = Instant::now();
        drop(s);
        assert!(t.elapsed() < Duration::from_millis(500));
    }

    #[test]
    fn integer_formats_round_trip_and_clip() {
        for v in [-1.0f32, -0.5, 0.0, 0.25, 1.0] {
            assert!((i16::from_f32(v).to_f32() - v).abs() < 1e-4);
            assert!((i32::from_f32(v).to_f32() - v).abs() < 1e-6);
        }
        assert_eq!(i32::from_f32(2.0), i32::MAX);
        assert_eq!(i16::from_f32(-2.0), i16::MIN);
    }
}
